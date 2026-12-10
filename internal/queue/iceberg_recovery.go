package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const icebergMaintenanceInterval = time.Minute

type deletedIcebergCatalog struct {
	ID       string
	TenantID string
}

// scheduleIcebergMaintenance is called both before the worker starts polling
// and periodically thereafter. Reconcile uses pg-boss's native twelve-hour
// singleton window, so frequent scheduling is cheap while still healing the
// remote-created/local-rollback window after a process restart. In fleet mode
// the global feature flag may be false even though individual tenants use
// Iceberg, so multitenant workers must schedule it unconditionally.
func (q *Queue) scheduleIcebergMaintenance(ctx context.Context) error {
	if err := q.recoverDeletedIcebergCatalogs(ctx); err != nil {
		return err
	}
	if !q.shouldScheduleIcebergReconcile() {
		return nil
	}
	return q.EnqueueReconcileIcebergCatalog(ctx)
}

func (q *Queue) shouldScheduleIcebergReconcile() bool {
	return q.cfg.IcebergEnabled || q.cfg.MultiTenant
}

// recoverDeletedIcebergCatalogs is a durable outbox repair pass. It covers an
// interrupted API enqueue, a terminal job whose retries were exhausted, and an
// active job abandoned by a crashed worker after its two-hour lease expired.
func (q *Queue) recoverDeletedIcebergCatalogs(ctx context.Context) error {
	if !q.cfg.PGQueueEnabled {
		return errors.New("Iceberg deletion recovery requires PG_QUEUE_ENABLE=true")
	}
	if q.db == nil {
		return errors.New("Iceberg deletion recovery control database is not configured")
	}

	catalogs := []deletedIcebergCatalog{}
	if err := q.db.Super(ctx, func(tx pgx.Tx) error {
		var rows pgx.Rows
		var err error
		if q.cfg.MultiTenant {
			rows, err = tx.Query(ctx, `
select id::text,tenant_id
from public.iceberg_catalogs
where deleted_at is not null
order by tenant_id,id`)
		} else {
			tenantID := strings.TrimSpace(q.cfg.TenantID)
			if tenantID == "" {
				tenantID = "default"
			}
			rows, err = tx.Query(ctx, `
select id::text,$1::text
from storage.buckets_analytics
where deleted_at is not null
order by id`, tenantID)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var catalog deletedIcebergCatalog
			if err := rows.Scan(&catalog.ID, &catalog.TenantID); err != nil {
				return err
			}
			catalogs = append(catalogs, catalog)
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("scan soft-deleted Iceberg catalogs: %w", err)
	}

	for _, catalog := range catalogs {
		payload, err := validateDeleteIcebergResourcesJob(newDeleteIcebergResourcesJob(catalog.TenantID, catalog.ID), q.cfg.MultiTenant)
		if err != nil {
			return err
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		if q.externalQueue {
			if err := q.queueDB.Super(ctx, func(tx pgx.Tx) error {
				return q.recoverExternalDeleteIcebergJobTx(ctx, tx, catalog, raw)
			}); err != nil {
				return fmt.Errorf("recover external Iceberg catalog deletion %s: %w", catalog.ID, err)
			}
			continue
		}
		if err := q.db.Super(ctx, func(tx pgx.Tx) error {
			return q.recoverDeleteIcebergJobTx(ctx, tx, catalog, raw)
		}); err != nil {
			return fmt.Errorf("recover Iceberg catalog deletion %s: %w", catalog.ID, err)
		}
	}
	return nil
}

// recoverExternalDeleteIcebergJobTx repairs the pg-boss half of a
// cross-database deletion intent. The catalog scan immediately before this
// call established that the control-plane tombstone still exists; workers are
// idempotent if the tombstone is concurrently completed.
func (q *Queue) recoverExternalDeleteIcebergJobTx(ctx context.Context, tx pgx.Tx, catalog deletedIcebergCatalog, payload []byte) error {
	if tx == nil {
		return errors.New("Iceberg deletion recovery queue transaction is required")
	}
	if _, err := uuid.Parse(catalog.ID); err != nil {
		return errors.New("Iceberg deletion recovery catalog ID must be a UUID")
	}
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "catalog:"+catalog.ID); err != nil {
		return err
	}
	var jobID uuid.UUID
	var state string
	var activeExpired bool
	err := tx.QueryRow(ctx, `
select id,state::text,
       state='active' and coalesce(started_on,created_on)+expire_in<=now()
from pgboss_v10.job
where name=$1 and singleton_key=$2 and state<>'cancelled'
order by case when state in ('created','retry','active') then 0 else 1 end,
         created_on desc
limit 1
for update`, DeleteIcebergResourcesQueueName, catalog.ID).Scan(&jobID, &state, &activeExpired)
	if errors.Is(err, pgx.ErrNoRows) {
		return enqueueIcebergJobTx(ctx, tx, DeleteIcebergResourcesQueueName, payload, catalog.ID, q.queueRetentionDays())
	}
	if err != nil {
		return err
	}
	if state == "created" || state == "retry" || (state == "active" && !activeExpired) {
		return nil
	}
	_, err = tx.Exec(ctx, `
update pgboss_v10.job
set state='retry',data=$3,priority=$4,retry_limit=$5,retry_count=0,
    retry_delay=$6,retry_backoff=false,start_after=now(),started_on=null,
    completed_on=null,output=null,expire_in=interval '1 hour' * $7,
    keep_until=greatest(keep_until,now()+($8::integer*interval '1 day'))
where name=$1 and id=$2`, DeleteIcebergResourcesQueueName, jobID, payload,
		icebergJobPriority, icebergJobRetryLimit, icebergJobRetryDelay, icebergJobExpireHours, q.queueRetentionDays())
	return err
}

func (q *Queue) recoverDeleteIcebergJobTx(ctx context.Context, tx pgx.Tx, catalog deletedIcebergCatalog, payload []byte) error {
	if tx == nil {
		return errors.New("Iceberg deletion recovery transaction is required")
	}
	if _, err := uuid.Parse(catalog.ID); err != nil {
		return errors.New("Iceberg deletion recovery catalog ID must be a UUID")
	}
	// This is the same lock key used by the API soft-delete and coordinator hard
	// delete, closing the race between their transactional enqueue and repair.
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "catalog:"+catalog.ID); err != nil {
		return err
	}
	// The discovery scan and this transaction are intentionally separate to keep
	// locks short. Recheck the tombstone after taking the same catalog lock as the
	// API/cleanup path so a concurrently completed hard delete cannot create a
	// stale job (which could otherwise require an already-removed tenant DB).
	var stillDeleted bool
	var err error
	if q.cfg.MultiTenant {
		err = tx.QueryRow(ctx, `
select exists(
  select 1 from public.iceberg_catalogs
  where id=$1 and tenant_id=$2 and deleted_at is not null
)`, catalog.ID, catalog.TenantID).Scan(&stillDeleted)
	} else {
		err = tx.QueryRow(ctx, `
select exists(
  select 1 from storage.buckets_analytics
  where id=$1 and deleted_at is not null
)`, catalog.ID).Scan(&stillDeleted)
	}
	if err != nil {
		return err
	}
	if !stillDeleted {
		return nil
	}

	var jobID uuid.UUID
	var state string
	var activeExpired bool
	err = tx.QueryRow(ctx, `
select id,state::text,
       state='active' and coalesce(started_on,created_on)+expire_in<=now()
from pgboss_v10.job
where name=$1 and singleton_key=$2 and state<>'cancelled'
order by case when state in ('created','retry','active') then 0 else 1 end,
         created_on desc
limit 1
for update`, DeleteIcebergResourcesQueueName, catalog.ID).Scan(&jobID, &state, &activeExpired)
	if errors.Is(err, pgx.ErrNoRows) {
		return enqueueIcebergJobTx(ctx, tx, DeleteIcebergResourcesQueueName, payload, catalog.ID, q.queueRetentionDays())
	}
	if err != nil {
		return err
	}
	if (state == "created" || state == "retry") || (state == "active" && !activeExpired) {
		return nil
	}

	// Terminal jobs are inconsistent while the control-plane tombstone still
	// exists, so revive the same row. Reusing it also bypasses the intended
	// twelve-hour singleton throttle without weakening that throttle for normal
	// producers.
	_, err = tx.Exec(ctx, `
update pgboss_v10.job
set state='retry',data=$3,priority=$4,retry_limit=$5,retry_count=0,
    retry_delay=$6,retry_backoff=false,start_after=now(),started_on=null,
    completed_on=null,output=null,expire_in=interval '1 hour' * $7,
    keep_until=greatest(keep_until,now()+($8::integer*interval '1 day'))
where name=$1 and id=$2`, DeleteIcebergResourcesQueueName, jobID, payload,
		icebergJobPriority, icebergJobRetryLimit, icebergJobRetryDelay, icebergJobExpireHours, q.queueRetentionDays())
	return err
}
