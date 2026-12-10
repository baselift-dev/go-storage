package queue

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test is opt-in because it owns and migrates the database in
// GO_STORAGE_TEST_DATABASE_URL. Use a disposable database, never a shared
// development database.
func TestIcebergQueuePersistenceIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	q := New(db, config.Config{PGQueueEnabled: true})
	catalogID := uuid.NewString()
	if err := q.EnqueueDeleteIcebergResources(t.Context(), "default", catalogID); err != nil {
		t.Fatal(err)
	}
	// Native's twelve-hour singleton window makes the duplicate a no-op.
	if err := q.EnqueueDeleteIcebergResources(t.Context(), "default", catalogID); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var count, priority, retryLimit, retryDelay, expireSeconds int
		var retryBackoff, hasSingletonOn bool
		var singletonKey, policy string
		if err := tx.QueryRow(t.Context(), `
select count(*)::int,max(priority),max(retry_limit),max(retry_delay),bool_and(not retry_backoff),
       max(singleton_key),bool_and(singleton_on is not null),
       extract(epoch from max(expire_in))::int,max(policy)
from pgboss_v10.job where name=$1 and singleton_key=$2`, DeleteIcebergResourcesQueueName, catalogID).
			Scan(&count, &priority, &retryLimit, &retryDelay, &retryBackoff, &singletonKey,
				&hasSingletonOn, &expireSeconds, &policy); err != nil {
			return err
		}
		if count != 1 || priority != 10 || retryLimit != 3 || retryDelay != 5 || !retryBackoff ||
			singletonKey != catalogID || !hasSingletonOn || expireSeconds != 7200 || policy != "exactly_once" {
			t.Fatalf("persisted job = count:%d priority:%d retries:%d/%d noBackoff:%v key:%q singleton:%v expire:%d policy:%q",
				count, priority, retryLimit, retryDelay, retryBackoff, singletonKey, hasSingletonOn, expireSeconds, policy)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	rolledBackID := uuid.NewString()
	rollbackMarker := errors.New("rollback test transaction")
	err = db.Super(t.Context(), func(tx pgx.Tx) error {
		if queued, err := q.EnqueueDeleteIcebergResourcesTx(t.Context(), tx, "default", rolledBackID); err != nil || !queued {
			return err
		}
		return rollbackMarker
	})
	if !errors.Is(err, rollbackMarker) {
		t.Fatalf("rollback transaction error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var count int
		if err := tx.QueryRow(t.Context(), `select count(*) from pgboss_v10.job where name=$1 and singleton_key=$2`, DeleteIcebergResourcesQueueName, rolledBackID).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			t.Fatalf("transactional enqueue survived rollback: %d jobs", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	deletedCatalogID := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.buckets_analytics(id,name,deleted_at)
values($1,'deleted-single-catalog',now())`, deletedCatalogID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.recoverDeletedIcebergCatalogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertRecoveredDeleteJob(t, db, deletedCatalogID, "default", "created", 0)

	// Retry exhaustion must not strand a control-plane tombstone. Native's
	// exactly_once trigger archives the terminal row immediately, so recovery
	// creates a fresh pending attempt rather than reviving an archived row.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update pgboss_v10.job set state='failed',retry_count=retry_limit,completed_on=now()
where name=$1 and singleton_key=$2`, DeleteIcebergResourcesQueueName, deletedCatalogID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.recoverDeletedIcebergCatalogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertRecoveredDeleteJob(t, db, deletedCatalogID, "default", "created", 0)

	// A crashed worker leaves an active row behind. It is revived only after the
	// job's execution lease expires, preventing concurrent live cleanup.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update pgboss_v10.job
set state='active',started_on=now()-interval '3 hours',expire_in=interval '2 hours',retry_count=2
where name=$1 and singleton_key=$2`, DeleteIcebergResourcesQueueName, deletedCatalogID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := q.recoverDeletedIcebergCatalogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertRecoveredDeleteJob(t, db, deletedCatalogID, "default", "retry", 0)

	// Multitenant control metadata is scanned even when the standalone worker's
	// global feature switch is off; the tenant identity is retained in payload.
	multiCatalogID := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.iceberg_catalogs(id,tenant_id,name,deleted_at)
values($1,'tenant-a','deleted-multi-catalog',now())`, multiCatalogID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	multiQueue := New(db, config.Config{PGQueueEnabled: true, MultiTenant: true, IcebergEnabled: false})
	if err := multiQueue.recoverDeletedIcebergCatalogs(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertRecoveredDeleteJob(t, db, multiCatalogID, "tenant-a", "created", 0)

	// Startup/periodic maintenance must schedule reconciliation in fleet mode
	// even when the worker's global flag is false. The native singleton contract
	// collapses repeated maintenance ticks into one durable job per window.
	if err := multiQueue.scheduleIcebergMaintenance(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := multiQueue.scheduleIcebergMaintenance(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var jobs int
		if err := tx.QueryRow(t.Context(), `
select count(*) from pgboss_v10.job
where name=$1 and singleton_key='iceberg-reconcile-catalog'`, ReconcileIcebergCatalogQueueName).Scan(&jobs); err != nil {
			return err
		}
		if jobs != 1 {
			t.Fatalf("durable reconcile jobs = %d, want 1", jobs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertRecoveredDeleteJob(t *testing.T, db *database.Pool, catalogID, tenantID, wantState string, wantRetryCount int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var state string
		var retryCount int
		var raw []byte
		if err := tx.QueryRow(t.Context(), `
select state::text,retry_count,data
from pgboss_v10.job
where name=$1 and singleton_key=$2
order by created_on desc limit 1`, DeleteIcebergResourcesQueueName, catalogID).
			Scan(&state, &retryCount, &raw); err != nil {
			return err
		}
		if state != wantState || retryCount != wantRetryCount {
			t.Fatalf("recovered job = state:%s retries:%d, want %s/%d", state, retryCount, wantState, wantRetryCount)
		}
		var payload deleteIcebergResourcesJob
		if err := json.Unmarshal(raw, &payload); err != nil {
			return err
		}
		if payload.CatalogID != catalogID || payload.Tenant.Ref != tenantID {
			t.Fatalf("recovered payload = %#v, want catalog %s tenant %s", payload, catalogID, tenantID)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
