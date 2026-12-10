package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

const (
	defaultTenantQueueBatchSize      = 32
	defaultTenantQueueJobLimit       = 16
	defaultTenantQueueConcurrency    = 2
	defaultTenantQueueConnectTimeout = 5 * time.Second
)

type tenantQueueRef struct {
	ID       string
	CursorID int
}

// RunWorker preserves the control-database worker and, in fleet mode without
// PG_QUEUE_CONNECTION_URL, adds a bounded poller for transactional outbox jobs
// written to tenant databases. A dedicated queue is central by definition and
// must not also scan tenant-local pg-boss schemas.
// The two loops share cancellation: a control-plane failure still terminates
// the process, while individual tenant failures remain isolated in the tenant
// poller.
func (q *Queue) RunWorker(ctx context.Context) error {
	return q.runWorker(ctx, nil)
}

// RunWorkerWithHeartbeat is the standalone-worker variant used by the
// readiness endpoint. A heartbeat represents a successful control queue poll;
// tenant-loop failures still cancel the process and are surfaced normally.
func (q *Queue) RunWorkerWithHeartbeat(ctx context.Context, heartbeat func()) error {
	return q.runWorker(ctx, heartbeat)
}

func (q *Queue) runWorker(ctx context.Context, heartbeat func()) error {
	if !q.cfg.MultiTenant || q.externalQueue {
		return q.RunWithHeartbeat(ctx, heartbeat)
	}
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errors := make(chan error, 2)
	go func() { errors <- q.RunWithHeartbeat(workerCtx, heartbeat) }()
	go func() { errors <- q.RunTenantDataPlane(workerCtx) }()

	first := <-errors
	cancel()
	second := <-errors
	if first != nil {
		return first
	}
	return second
}

// RunTenantDataPlane fairly walks public.tenants by cursor_id and drains only
// the data-plane queues whose outbox rows are committed in tenant databases.
// Each tenant visit uses a bounded pool and closes it after the visit, so
// concurrent S3/delete batches cannot create an unbounded fleet of idle
// connections.
func (q *Queue) RunTenantDataPlane(ctx context.Context) error {
	if !q.cfg.MultiTenant || q.externalQueue {
		return nil
	}
	batchSize := q.cfg.PGQueueTenantBatchSize
	if batchSize < 1 {
		batchSize = defaultTenantQueueBatchSize
	}
	jobLimit := q.cfg.PGQueueTenantJobLimit
	if jobLimit < 1 {
		jobLimit = defaultTenantQueueJobLimit
	}
	concurrency := q.cfg.PGQueueTenantConcurrency
	if concurrency < 1 {
		concurrency = defaultTenantQueueConcurrency
	}
	if concurrency > 32 {
		concurrency = 32
	}
	connectTimeout := q.cfg.PGQueueTenantConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = defaultTenantQueueConnectTimeout
	}
	pollInterval := q.cfg.PGQueuePollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	cursor := 0
	for {
		var tenants []tenantQueueRef
		err := retryWorkerDatabaseOperation(ctx, "tenant-list", func(ctx context.Context) error {
			var err error
			tenants, err = q.nextTenantQueueBatch(ctx, cursor, batchSize)
			return err
		}, defaultWorkerRetryPolicy())
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("list tenant queue databases: %w", err)
		}
		for _, tenant := range tenants {
			if ctx.Err() != nil {
				return nil
			}
			cursor = tenant.CursorID
			q.drainTenantDataPlane(ctx, tenant.ID, jobLimit, concurrency, connectTimeout)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (q *Queue) drainTenantDataPlane(ctx context.Context, tenantID string, jobLimit, concurrency int, connectTimeout time.Duration) {
	databaseURL, err := controlplane.LoadDatabaseURL(ctx, q.db, q.cfg.EncryptionKey, tenantID)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		slog.Warn("tenant queue poll skipped", "tenant_id", tenantID, "stage", "database_url")
		return
	}
	connectCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	maxConnections := concurrency
	tenantDB, err := database.OpenWithMaxConnections(connectCtx, databaseURL, &maxConnections)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		// database.Open errors can include connection strings. Do not attach the
		// error or URL to fleet logs; tenant and stage are sufficient to act.
		slog.Warn("tenant queue poll skipped", "tenant_id", tenantID, "stage", "connect")
		return
	}
	defer tenantDB.Close()

	disabledEvents, err := controlplane.LoadDisabledEvents(ctx, q.db, tenantID)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("tenant queue poll skipped", "tenant_id", tenantID, "stage", "event_config")
		}
		return
	}
	tenantConfig := q.cfg
	tenantConfig.TenantDisableEvents = disabledEvents
	tenantQueue := New(tenantDB, tenantConfig)
	tenantQueue.tenantDataPlane = true
	tenantQueue.tenantID = tenantID
	if err := tenantQueue.cleanupExpiredTUS(ctx, tenantDB, tenantID, jobLimit); err != nil && ctx.Err() == nil {
		slog.Warn("tenant queue poll skipped", "tenant_id", tenantID, "stage", "tus_cleanup")
		return
	}
	if _, err := tenantQueue.drainDataPlaneConcurrent(ctx, tenantID, jobLimit, concurrency); err != nil && ctx.Err() == nil {
		// As above, query errors may echo connection metadata. Keep this log
		// deliberately URL-free and continue to the next tenant.
		slog.Warn("tenant queue poll skipped", "tenant_id", tenantID, "stage", "drain")
	}
}

// drainDataPlaneConcurrent claims independent batches from the same tenant
// queue with a bounded number of workers. Each worker still uses the normal
// pg-boss SKIP LOCKED claim and preserves the existing fail/complete
// transitions; the concurrency only removes the serialized S3/delete wait
// between batches. The caller sizes the tenant database pool to this bound.
func (q *Queue) drainDataPlaneConcurrent(ctx context.Context, expectedTenantID string, limit, concurrency int) (int, error) {
	if concurrency <= 1 {
		return q.drainDataPlane(ctx, expectedTenantID, limit)
	}
	if concurrency > 32 {
		concurrency = 32
	}

	var (
		waitGroup sync.WaitGroup
		mutex     sync.Mutex
		processed int
		firstErr  error
	)
	for worker := 0; worker < concurrency; worker++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			count, err := q.drainDataPlane(ctx, expectedTenantID, limit)
			mutex.Lock()
			processed += count
			if firstErr == nil && err != nil {
				firstErr = err
			}
			mutex.Unlock()
		}()
	}
	waitGroup.Wait()
	return processed, firstErr
}

func (q *Queue) nextTenantQueueBatch(ctx context.Context, cursor, limit int) ([]tenantQueueRef, error) {
	if limit < 1 {
		return nil, nil
	}
	result := make([]tenantQueueRef, 0, limit)
	err := q.db.Super(ctx, func(tx pgx.Tx) error {
		appendRows := func(query string, args ...any) error {
			rows, err := tx.Query(ctx, query, args...)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var tenant tenantQueueRef
				if err := rows.Scan(&tenant.ID, &tenant.CursorID); err != nil {
					return err
				}
				result = append(result, tenant)
			}
			return rows.Err()
		}
		if err := appendRows(`select id,cursor_id from public.tenants where cursor_id > $1 order by cursor_id limit $2`, cursor, limit); err != nil {
			return err
		}
		remaining := limit - len(result)
		if remaining == 0 || cursor == 0 {
			return nil
		}
		return appendRows(`select id,cursor_id from public.tenants where cursor_id <= $1 order by cursor_id limit $2`, cursor, remaining)
	})
	return result, err
}

func (q *Queue) claimDataPlane(ctx context.Context, limit int) ([]Job, error) {
	if limit < 1 {
		limit = 1
	}
	if _, _, err := q.maintainPgBoss(ctx, pgBossMaintenanceBatchSize); err != nil {
		return nil, err
	}
	jobs := make([]Job, 0, limit)
	err := q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		if _, err := recoverExpiredActiveTx(ctx, tx, []string{
			WebhookQueueName, ObjectAdminDeleteQueueName, ObjectAdminDeleteAllBeforeQueueName, BlobDeleteQueueName,
		}, max(limit*4, 64)); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
with candidates as (
  select name,id from pgboss_v10.job
  where state in ('created','retry') and start_after <= clock_timestamp()
    and name in ('webhooks','object:admin:delete','object:admin:delete-all-before','go-storage:blob:delete')
  order by priority desc, created_on asc
  for update skip locked limit $1
)
update pgboss_v10.job q
set state='active', started_on=clock_timestamp(), retry_count=case when q.started_on is null then q.retry_count else q.retry_count+1 end
from candidates c where q.name=c.name and q.id=c.id
returning q.id,q.name,q.data,q.retry_limit,q.retry_count,q.retry_delay,q.retry_backoff,
          coalesce(q.dead_letter,''),q.started_on`, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var job Job
			if err := rows.Scan(&job.ID, &job.Name, &job.Data, &job.RetryLimit, &job.RetryCount,
				&job.RetryDelay, &job.RetryBackoff, &job.DeadLetter, &job.StartedOn); err != nil {
				return err
			}
			jobs = append(jobs, job)
		}
		return rows.Err()
	})
	return jobs, err
}

func (q *Queue) drainDataPlane(ctx context.Context, expectedTenantID string, limit int) (int, error) {
	jobs, err := q.claimDataPlane(ctx, limit)
	if err != nil {
		return 0, err
	}
	for _, job := range jobs {
		if err := validateDataPlaneTenant(job, expectedTenantID); err != nil {
			if failErr := q.fail(ctx, job, err); failErr != nil {
				return len(jobs), fmt.Errorf("reject tenant job %s: %w (mark failed: %v)", job.ID, err, failErr)
			}
			continue
		}
		if err := q.handle(ctx, job); err != nil {
			if failErr := q.fail(ctx, job, err); failErr != nil {
				return len(jobs), fmt.Errorf("handle tenant job %s: %w (mark failed: %v)", job.ID, err, failErr)
			}
			continue
		}
		if err := q.complete(ctx, job); err != nil {
			return len(jobs), err
		}
	}
	return len(jobs), nil
}

// validateDataPlaneTenant binds an outbox payload to the control-plane tenant
// whose database is currently being drained. Tenant databases are separate
// trust domains, but all of them share the same physical object namespace;
// trusting a forged payload here would permit cross-tenant blob deletion.
func validateDataPlaneTenant(job Job, expectedTenantID string) error {
	if expectedTenantID == "" {
		return fmt.Errorf("expected tenant id is required")
	}
	var actual string
	switch job.Name {
	case WebhookQueueName:
		var payload webhookJob
		if err := json.Unmarshal(job.Data, &payload); err != nil {
			return fmt.Errorf("decode webhook tenant: %w", err)
		}
		actual = payload.Tenant.Ref
	case ObjectAdminDeleteQueueName:
		var payload objectAdminDeleteJob
		if err := json.Unmarshal(job.Data, &payload); err != nil {
			return fmt.Errorf("decode object delete tenant: %w", err)
		}
		actual = payload.Tenant.Ref
	case ObjectAdminDeleteAllBeforeQueueName:
		var payload objectAdminDeleteAllBeforeJob
		if err := json.Unmarshal(job.Data, &payload); err != nil {
			return fmt.Errorf("decode empty bucket tenant: %w", err)
		}
		actual = payload.Tenant.Ref
	case BlobDeleteQueueName:
		var payload blobDeleteJob
		if err := json.Unmarshal(job.Data, &payload); err != nil {
			return fmt.Errorf("decode blob delete tenant: %w", err)
		}
		actual = payload.TenantID
	default:
		return fmt.Errorf("unsupported tenant data-plane queue %q", job.Name)
	}
	if actual == "" || actual != expectedTenantID {
		return fmt.Errorf("tenant job does not belong to selected tenant")
	}
	return nil
}
