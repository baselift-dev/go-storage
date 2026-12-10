package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// Run polls until context cancellation. The worker is deliberately a separate
// process entrypoint, while the API may opt into an embedded worker for local
// development through PG_QUEUE_ENABLE_WORKERS.
func (q *Queue) Run(ctx context.Context) error {
	return q.run(ctx, nil)
}

// RunWithHeartbeat reports completed poll cycles to the standalone worker's
// readiness endpoint. The callback runs only after startup coordination and a
// successful drain, so a listening process is not mistaken for a usable
// consumer.
func (q *Queue) RunWithHeartbeat(ctx context.Context, heartbeat func()) error {
	return q.run(ctx, heartbeat)
}

func (q *Queue) run(ctx context.Context, heartbeat func()) error {
	ticker := time.NewTicker(q.cfg.PGQueuePollInterval)
	defer ticker.Stop()
	icebergMaintenanceTicker := time.NewTicker(icebergMaintenanceInterval)
	defer icebergMaintenanceTicker.Stop()
	var migrationTicker *time.Ticker
	if migrationRescanEnabled(q.cfg.DBMigrationStrategy) {
		migrationTicker = time.NewTicker(q.cfg.DBMigrationPollInterval)
		defer migrationTicker.Stop()
	}
	var migrationScanAfter tenantMigrationScanCursor
	nextTUSCleanup := time.Time{}
	operations := workerLoopOperations{
		startupMigrations: func(ctx context.Context) error {
			if q.cfg.DBMigrationStrategy == "full_fleet" {
				return q.enqueueAllOutstandingMigrations(ctx, q.cfg.DBMigrationBatchSize)
			}
			return nil
		},
		icebergMaintenance: q.scheduleIcebergMaintenance,
		// Native invokes catalog-ID repair unconditionally: fleet tenants can
		// enable Iceberg even when the process-level feature flag is false.
		icebergSync: q.EnqueueSyncIcebergCatalogIDs,
		maintain: func(ctx context.Context) error {
			_, _, err := q.maintainPgBoss(ctx, pgBossMaintenanceBatchSize)
			return err
		},
		tusCleanup: func(ctx context.Context) error {
			if !q.cfg.MultiTenant && !time.Now().Before(nextTUSCleanup) {
				if err := q.cleanupExpiredTUS(ctx, q.db, q.cfg.TenantID, 100); err != nil {
					return fmt.Errorf("clean expired resumable uploads: %w", err)
				}
				// A failed cleanup never postpones the next retry for a minute.
				nextTUSCleanup = time.Now().Add(time.Minute)
			}
			return nil
		},
		drain: func(ctx context.Context) error {
			_, err := q.Drain(ctx, 16)
			return err
		},
		migrationRescan: func(ctx context.Context) error {
			// full_fleet performs an eager keyset walk above, then keeps rescanning
			// one bounded page. A previous-generation exactly-once job can hold the
			// tenant singleton during startup; after that job terminates, a later
			// scan must enqueue the outstanding current generation. Keep the cursor
			// unchanged until the complete page has been durably scheduled.
			next, err := q.enqueueOutstandingMigrationBatch(ctx, migrationScanAfter, q.cfg.DBMigrationBatchSize)
			if err == nil {
				migrationScanAfter = next
			}
			return err
		},
	}
	err := runWorkerLoop(ctx, operations, workerLoopSignals{
		poll: ticker.C, iceberg: icebergMaintenanceTicker.C, migration: migrationTicks(migrationTicker),
	}, heartbeat, defaultWorkerRetryPolicy())
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (q *Queue) cleanupExpiredTUS(ctx context.Context, db *database.Pool, tenantID string, limit int) error {
	tenantQueue := q
	if db != q.db {
		tenantQueue = New(db, q.cfg)
	}
	service := storage.New(db, nil, tenantID, q.cfg.TUSUseFileVersionSeparator)
	service.SetTUSExpiry(q.cfg.TUSURLExpiry)
	service.SetLifecycleEventSink(tenantQueue)
	_, err := service.CleanupExpiredResumables(ctx, limit)
	return err
}

func migrationTicks(ticker *time.Ticker) <-chan time.Time {
	if ticker == nil {
		return nil
	}
	return ticker.C
}

func migrationRescanEnabled(strategy string) bool {
	return strategy == "progressive" || strategy == "full_fleet"
}

// enqueueOutstandingMigrationBatch advances one bounded keyset page per tick.
// Reaching the end wraps to zero for the following tick, so tenants at high
// cursor IDs cannot be starved by a permanently outstanding low-cursor page,
// while earlier conflicts are retried on every subsequent pass.
type tenantMigrationScanCursor struct {
	CursorID int64
	TenantID string
}

func (q *Queue) enqueueOutstandingMigrationBatch(ctx context.Context, after tenantMigrationScanCursor, limit int) (tenantMigrationScanCursor, error) {
	next, more, err := q.enqueueOutstandingMigrationPage(ctx, after, limit)
	if err != nil {
		return after, err
	}
	if !more {
		return tenantMigrationScanCursor{}, nil
	}
	return next, nil
}

// enqueueAllOutstandingMigrations walks the outstanding tenant set with a
// stable keyset. It intentionally does not wait for workers to change the
// migration state between pages: doing so would either enqueue only one page
// at startup or repeatedly select the same page forever. cursor_id is the
// control-plane's immutable, monotonic pagination key, so advancing by its
// last value is deterministic and bounded for a finite tenant set.
func (q *Queue) enqueueAllOutstandingMigrations(ctx context.Context, limit int) error {
	if limit < 1 {
		return nil
	}
	var after tenantMigrationScanCursor
	for {
		next, more, err := q.enqueueOutstandingMigrationPage(ctx, after, limit)
		if err != nil {
			return err
		}
		if !more {
			return nil
		}
		after = next
	}
}

// enqueueOutstandingMigrationPage queues one sorted page and returns the
// cursor for the following page. more is false when there were no outstanding
// tenants in this page.
func (q *Queue) enqueueOutstandingMigrationPage(ctx context.Context, after tenantMigrationScanCursor, limit int) (next tenantMigrationScanCursor, more bool, err error) {
	if limit < 1 {
		return tenantMigrationScanCursor{}, false, nil
	}
	type tenant struct {
		id       string
		cursorID int64
	}
	tenants := []tenant{}
	err = q.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
select t.cursor_id,t.id
from public.tenants t
where (t.cursor_id > $1 or (t.cursor_id=$1 and t.id>$2))
  and (coalesce(t.migrations_version, '') <> $3 or coalesce(t.migrations_status, '') <> 'COMPLETED')
order by t.cursor_id,t.id
limit $4`, after.CursorID, after.TenantID, database.CurrentBootstrapVersion, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var row tenant
			if err := rows.Scan(&row.cursorID, &row.id); err != nil {
				return err
			}
			tenants = append(tenants, row)
		}
		return rows.Err()
	})
	if err != nil {
		return tenantMigrationScanCursor{}, false, err
	}
	for _, tenant := range tenants {
		if err := q.EnqueueTenantMigration(ctx, tenant.id, database.CurrentBootstrapVersion); err != nil {
			return tenantMigrationScanCursor{}, false, err
		}
	}
	if len(tenants) == 0 {
		return tenantMigrationScanCursor{}, false, nil
	}
	last := tenants[len(tenants)-1]
	return tenantMigrationScanCursor{CursorID: last.cursorID, TenantID: last.id}, true, nil
}

func (q *Queue) handle(ctx context.Context, job Job) error {
	switch job.Name {
	case WebhookQueueName:
		var payload webhookJob
		if err := json.Unmarshal(job.Data, &payload); err != nil {
			return fmt.Errorf("decode webhook payload: %w", err)
		}
		return q.deliverWebhook(ctx, payload)
	case TenantMigrationQueueName:
		return q.runTenantMigration(ctx, job)
	case MoveJobsQueueName:
		return q.runMoveJobs(ctx, job)
	case ObjectAdminDeleteQueueName:
		return q.runObjectAdminDelete(ctx, job)
	case ObjectAdminDeleteAllBeforeQueueName:
		return q.runObjectAdminDeleteAllBefore(ctx, job)
	case BackupObjectQueueName:
		return q.runBackupObject(ctx, job)
	case JWKCreateQueueName:
		return q.runJWKCreate(ctx, job)
	case JWKRollQueueName:
		return q.runJWKRoll(ctx, job)
	case TenantMigrationResetQueueName:
		return q.runTenantMigrationReset(ctx, job)
	case DeleteIcebergResourcesQueueName:
		return q.runDeleteIcebergResources(ctx, job)
	case ReconcileIcebergCatalogQueueName:
		return q.runReconcileIcebergCatalog(ctx, job)
	case SyncIcebergCatalogIDsQueueName:
		return q.runSyncIcebergCatalogIDs(ctx, job)
	case BlobDeleteQueueName:
		return q.runBlobDelete(ctx, job)
	default:
		return fmt.Errorf("unsupported queue %q", job.Name)
	}
}

type objectAdminDeleteJob struct {
	Name     string `json:"name"`
	BucketID string `json:"bucketId"`
	Version  string `json:"version"`
	Tenant   struct {
		Ref string `json:"ref"`
	} `json:"tenant"`
}

type blobDeleteJob struct {
	TenantID string `json:"tenantId"`
	Key      string `json:"key"`
}

type backupObjectJob struct {
	Name           string `json:"name"`
	BucketID       string `json:"bucketId"`
	Version        string `json:"version"`
	Size           int64  `json:"size"`
	DeleteOriginal bool   `json:"deleteOriginal"`
	Tenant         struct {
		Ref string `json:"ref"`
	} `json:"tenant"`
}

type objectAdminDeleteAllBeforeJob struct {
	Before   string `json:"before"`
	BucketID string `json:"bucketId"`
	Tenant   struct {
		Ref string `json:"ref"`
	} `json:"tenant"`
}

func decodeJWKJob(raw []byte) (jwksJob, error) {
	var payload jwksJob
	if err := json.Unmarshal(raw, &payload); err != nil {
		return jwksJob{}, fmt.Errorf("decode JWK job: %w", err)
	}
	if payload.TenantID == "" {
		payload.TenantID = payload.Tenant.Ref
	}
	if payload.TenantID == "" || (payload.Tenant.Ref != "" && payload.Tenant.Ref != payload.TenantID) {
		return jwksJob{}, fmt.Errorf("invalid JWK job payload")
	}
	if payload.KeyType != "" {
		keyType, err := jwks.NormalizeURLSigningJWKType(payload.KeyType)
		if err != nil {
			return jwksJob{}, fmt.Errorf("invalid JWK job payload: %w", err)
		}
		payload.KeyType = keyType
	}
	return payload, nil
}

func (q *Queue) runJWKCreate(ctx context.Context, job Job) error {
	payload, err := decodeJWKJob(job.Data)
	if err != nil {
		return err
	}
	keyType := payload.KeyType
	if keyType == "" {
		keyType = q.cfg.URLSigningJWKType
	}
	_, _, err = jwks.EnsureURLSigningKeyWithType(ctx, q.db, payload.TenantID, q.cfg.EncryptionKey, keyType)
	return err
}

func (q *Queue) runJWKRoll(ctx context.Context, job Job) error {
	payload, err := decodeJWKJob(job.Data)
	if err != nil {
		return err
	}
	keyType := payload.KeyType
	if keyType == "" {
		keyType = q.cfg.URLSigningJWKType
	}
	_, _, err = jwks.RollURLSigningKeyWithType(ctx, q.db, payload.TenantID, q.cfg.EncryptionKey, keyType)
	return err
}

func (q *Queue) runTenantMigrationReset(ctx context.Context, job Job) error {
	if job.Name != TenantMigrationResetQueueName {
		return fmt.Errorf("invalid tenant migration reset job name %q", job.Name)
	}
	var payload tenantMigrationResetJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode tenant migration reset payload: %w", err)
	}
	if payload.TenantID == "" {
		payload.TenantID = payload.Tenant.Ref
	}
	if payload.Version != TenantMigrationPayloadVersion || payload.UntilMigration != database.CurrentBootstrapVersion ||
		payload.TenantID == "" || payload.Tenant.Ref != payload.TenantID {
		return fmt.Errorf("invalid tenant migration reset payload")
	}
	return q.resetTenantMigration(ctx, payload.TenantID, payload.UntilMigration)
}

func (q *Queue) resetTenantMigration(ctx context.Context, tenantID, untilMigration string) error {
	if untilMigration != database.CurrentBootstrapVersion {
		return fmt.Errorf("unsupported migration %q: only %q is available", untilMigration, database.CurrentBootstrapVersion)
	}
	if err := q.setTenantMigrationResetState(ctx, tenantID, "PENDING"); err != nil {
		return err
	}
	if !q.cfg.PGQueueEnabled {
		if err := q.migrateTenant(ctx, tenantID); err != nil {
			if stateErr := q.setTenantMigrationState(ctx, tenantID, "FAILED"); stateErr != nil {
				return fmt.Errorf("migrate tenant %s: %w (record failed state: %v)", tenantID, err, stateErr)
			}
			return fmt.Errorf("migrate tenant %s: %w", tenantID, err)
		}
		return q.setTenantMigrationState(ctx, tenantID, "COMPLETED")
	}
	result, err := q.EnqueueTenantMigrationWithResult(ctx, tenantID, untilMigration)
	if err != nil {
		return err
	}
	if result == TenantMigrationEnqueueBlocked {
		return fmt.Errorf("tenant migration %q is blocked by an incompatible active job", tenantID)
	}
	return nil
}

func (q *Queue) runObjectAdminDelete(ctx context.Context, job Job) error {
	var payload objectAdminDeleteJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode object admin delete payload: %w", err)
	}
	if !validQueueNamespaceComponent(payload.Tenant.Ref) || !validQueueNamespaceComponent(payload.BucketID) || storage.ValidateObjectName(payload.Name) != nil {
		return fmt.Errorf("invalid object admin delete payload")
	}
	store, err := blob.New(q.cfg)
	if err != nil {
		return err
	}
	key := queueObjectKey(q.cfg, payload.Tenant.Ref, payload.BucketID, payload.Name, payload.Version)
	if err := store.Delete(ctx, key); err != nil {
		return err
	}
	if payload.Version == "" {
		return nil
	}
	// Native Storage persists an optional version sidecar at <key>.info. Go's
	// own blob adapters do not create it, but removing it preserves cleanup
	// semantics when a worker drains jobs from a shared native deployment.
	return store.Delete(ctx, key+".info")
}

func (q *Queue) runBlobDelete(ctx context.Context, job Job) error {
	var payload blobDeleteJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode staging blob delete payload: %w", err)
	}
	if !validQueueNamespaceComponent(payload.TenantID) || !strings.HasPrefix(payload.Key, payload.TenantID+"/__tus/") || path.Clean(payload.Key) != payload.Key {
		return fmt.Errorf("invalid staging blob delete payload")
	}
	store, err := blob.New(q.cfg)
	if err != nil {
		return err
	}
	return store.Delete(ctx, payload.Key)
}

// runObjectAdminDeleteAllBefore mirrors the upstream retention worker. It
// atomically removes metadata and writes one durable object:admin:delete job
// for every physical version. Blob I/O is deliberately left to those jobs: a
// provider failure can then be retried without rolling back live metadata that
// already points at an object another iteration may have deleted.
//
// The upstream service limits one S3 delete request to 1,000 keys; because a
// worker also deletes a possible .info sidecar, its object batch is 500.
func (q *Queue) runObjectAdminDeleteAllBefore(ctx context.Context, job Job) error {
	var payload objectAdminDeleteAllBeforeJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode object admin delete-all-before payload: %w", err)
	}
	before, err := time.Parse(time.RFC3339, payload.Before)
	if err != nil {
		return fmt.Errorf("invalid object admin delete-all-before timestamp: %w", err)
	}
	if payload.Tenant.Ref == "" || payload.BucketID == "" {
		return fmt.Errorf("invalid object admin delete-all-before payload")
	}
	// Queue jobs live in the control-plane database, while a dynamic tenant can
	// have its own metadata database. Reopen that tenant database only for this
	// worker invocation, exactly as the upstream event creates tenant storage.
	target := q.db
	var tenantDB *database.Pool
	if q.cfg.MultiTenant && !q.tenantDataPlane {
		url, err := q.tenantDatabaseURL(ctx, payload.Tenant.Ref)
		if err != nil {
			return err
		}
		tenantDB, err = database.Open(ctx, url)
		if err != nil {
			return err
		}
		defer tenantDB.Close()
		target = tenantDB
	}
	if q.tenantDataPlane && payload.Tenant.Ref != q.tenantID {
		return fmt.Errorf("empty bucket job does not belong to selected tenant")
	}

	type deletedObject struct {
		Name     string
		Version  string
		Metadata map[string]any
	}
	deleted := make([]deletedObject, 0, 500)
	postCommitDeletes := make([]storage.ObjectDeleteEvent, 0, 500)
	postCommitLifecycles := make([]storage.LifecycleEvent, 0, 500)
	more := false
	err = target.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
select id::text
from storage.objects
where bucket_id=$1 and created_at < $2
order by created_at,id
limit 501`, payload.BucketID, before)
		if err != nil {
			return err
		}
		ids := make([]string, 0, 501)
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		if len(ids) > 500 {
			more = true
			ids = ids[:500]
		}
		if len(ids) == 0 {
			return nil
		}
		deletedRows, err := tx.Query(ctx, `
delete from storage.objects
where id = any($1::uuid[])
returning name,version,metadata`, ids)
		if err != nil {
			return err
		}
		defer deletedRows.Close()
		for deletedRows.Next() {
			var object deletedObject
			var metadata []byte
			if err := deletedRows.Scan(&object.Name, &object.Version, &metadata); err != nil {
				return err
			}
			if len(metadata) > 0 && string(metadata) != "null" {
				if err := json.Unmarshal(metadata, &object.Metadata); err != nil {
					return err
				}
			}
			deleted = append(deleted, object)
		}
		if err := deletedRows.Err(); err != nil {
			return err
		}
		for _, object := range deleted {
			deleteEvent := storage.ObjectDeleteEvent{
				TenantID: payload.Tenant.Ref,
				BucketID: payload.BucketID,
				Name:     object.Name,
				Version:  object.Version,
			}
			queued, err := q.EnqueueObjectDeleteTx(ctx, tx, deleteEvent)
			if err != nil {
				return err
			}
			if !queued {
				if !q.externalQueue {
					return fmt.Errorf("retention requires durable object deletion queue")
				}
				postCommitDeletes = append(postCommitDeletes, deleteEvent)
			}
			lifecycleEvent := storage.LifecycleEvent{
				Type:     "ObjectRemoved:Delete",
				TenantID: payload.Tenant.Ref,
				BucketID: payload.BucketID,
				Name:     object.Name,
				Version:  object.Version,
				Metadata: object.Metadata,
			}
			lifecycleQueued, err := q.EnqueueLifecycleTx(ctx, tx, lifecycleEvent)
			if err != nil {
				return err
			}
			if !lifecycleQueued {
				postCommitLifecycles = append(postCommitLifecycles, lifecycleEvent)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, event := range postCommitDeletes {
		queued, queueErr := q.EnqueueObjectDelete(ctx, event)
		if queueErr != nil {
			return fmt.Errorf("metadata was deleted but object cleanup enqueue failed: %w", queueErr)
		}
		if !queued {
			return fmt.Errorf("retention requires durable object deletion queue")
		}
	}
	for _, event := range postCommitLifecycles {
		if queueErr := q.EnqueueLifecycle(ctx, event); queueErr != nil {
			return fmt.Errorf("metadata was deleted but lifecycle enqueue failed: %w", queueErr)
		}
	}
	if !more {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return q.enqueueWithPolicy(ctx, ObjectAdminDeleteAllBeforeQueueName, raw, payload.Tenant.Ref+"/"+payload.BucketID, 0, 10, "standard")
}

func (q *Queue) runBackupObject(ctx context.Context, job Job) error {
	var payload backupObjectJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode backup object payload: %w", err)
	}
	if !validQueueNamespaceComponent(payload.Tenant.Ref) || !validQueueNamespaceComponent(payload.BucketID) ||
		storage.ValidateObjectName(payload.Name) != nil || !validQueueNamespaceComponent(payload.Version) {
		return fmt.Errorf("invalid backup object payload")
	}
	store, err := blob.New(q.cfg)
	if err != nil {
		return err
	}
	source := queueObjectKey(q.cfg, payload.Tenant.Ref, payload.BucketID, payload.Name, payload.Version)
	body, info, err := store.Get(ctx, source)
	if err != nil {
		return err
	}
	defer body.Close()
	if _, err := store.Put(ctx, "__internal/"+source, body, info.Size, info.ContentType, info.UserMetadata); err != nil {
		return err
	}
	if payload.DeleteOriginal {
		if err := store.Delete(ctx, source); err != nil {
			return err
		}
		return store.Delete(ctx, source+".info")
	}
	return nil
}

func queueObjectKey(cfg config.Config, tenant, bucket, name, version string) string {
	key := tenant + "/" + bucket + "/" + name
	if version == "" {
		return key
	}
	if cfg.TUSUseFileVersionSeparator {
		return key + "-$v-" + version
	}
	return key + "/" + version
}

func validQueueNamespaceComponent(value string) bool {
	return value != "" && value != "." && value != ".." &&
		!strings.ContainsAny(value, "/\\\x00")
}

func (q *Queue) runMoveJobs(ctx context.Context, job Job) error {
	var payload moveJobsJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode move jobs payload: %w", err)
	}
	if payload.FromQueue == "" || payload.ToQueue == "" {
		return fmt.Errorf("invalid move jobs payload")
	}
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, "select pg_try_advisory_xact_lock($1)", int64(-5525285245963000611)).Scan(&locked); err != nil {
			return err
		}
		if !locked {
			return nil
		}
		if err := ensureQueueTxWithRetention(ctx, tx, payload.ToQueue+"-dead-letter", "standard", 0, "", q.queueRetentionDays()); err != nil {
			return err
		}
		if err := ensureQueueTxWithRetention(ctx, tx, payload.ToQueue, "standard", q.cfg.PGQueueRetryLimit, payload.ToQueue+"-dead-letter", q.queueRetentionDays()); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
insert into pgboss_v10.job(id,name,priority,data,retry_limit,retry_count,retry_delay,retry_backoff,start_after,singleton_key,singleton_on,expire_in,created_on,keep_until,output,dead_letter,policy,state)
select id,$2,priority,data,retry_limit,retry_count,retry_delay,retry_backoff,start_after,singleton_key,singleton_on,expire_in,created_on,keep_until,output,$3,'standard','created'
from pgboss_v10.job
where name=$1 and state in ('created','active','retry')
on conflict do nothing`, payload.FromQueue, payload.ToQueue, payload.ToQueue+"-dead-letter")
		if err != nil {
			return err
		}
		if payload.DeleteJobsFromOriginalQueue {
			_, err = tx.Exec(ctx, "delete from pgboss_v10.job where name=$1 and state in ('created','active','retry')", payload.FromQueue)
		}
		return err
	})
}

func (q *Queue) runTenantMigration(ctx context.Context, job Job) error {
	if job.Name != TenantMigrationQueueName {
		return fmt.Errorf("invalid tenant migration queue %q", job.Name)
	}
	var payload tenantMigrationJob
	if err := json.Unmarshal(job.Data, &payload); err != nil {
		return fmt.Errorf("decode tenant migration payload: %w", err)
	}
	if payload.Version != TenantMigrationPayloadVersion {
		return fmt.Errorf("unsupported tenant migration payload version %q", payload.Version)
	}
	if payload.UpToMigration != database.CurrentBootstrapVersion {
		return fmt.Errorf("unsupported tenant migration target %q: require %q", payload.UpToMigration, database.CurrentBootstrapVersion)
	}
	tenantID := payload.Tenant.Ref
	if tenantID == "" {
		tenantID = payload.TenantID
	}
	if tenantID == "" || (payload.TenantID != "" && payload.TenantID != tenantID) {
		return fmt.Errorf("invalid tenant migration payload")
	}

	err := q.migrateTenant(ctx, tenantID)
	if err != nil {
		status := "FAILED"
		if job.RetryCount >= job.RetryLimit {
			status = "FAILED_STALE"
		}
		_ = q.setTenantMigrationState(ctx, tenantID, status)
		return fmt.Errorf("migrate tenant %s: %w", tenantID, err)
	}
	return q.setTenantMigrationState(ctx, tenantID, "COMPLETED")
}

func (q *Queue) migrateTenant(ctx context.Context, tenantID string) error {
	bootstrapOptions, err := controlplane.LoadTenantBootstrapOptions(ctx, q.db, q.cfg.EncryptionKey, tenantID)
	if err != nil {
		return err
	}
	bootstrapOptions.VectorEnabled = bootstrapOptions.VectorEnabled || q.cfg.VectorEnabled
	targets, err := controlplane.LoadDatabaseTargets(ctx, q.db, q.cfg.EncryptionKey, tenantID)
	if err != nil {
		return err
	}
	tenantDB, err := database.Open(ctx, targets.MigrationURL)
	if err != nil {
		return err
	}
	defer tenantDB.Close()
	if err := controlplane.BootstrapTenantDatabase(ctx, tenantDB, q.cfg, bootstrapOptions); err != nil {
		return err
	}
	runtimeDB := tenantDB
	if targets.RuntimeURL != targets.MigrationURL {
		runtimeDB, err = database.Open(ctx, targets.RuntimeURL)
		if err != nil {
			return fmt.Errorf("open tenant runtime database: %w", err)
		}
		defer runtimeDB.Close()
	}
	return controlplane.VerifySameStorageDatabase(ctx, tenantDB, runtimeDB)
}

func (q *Queue) tenantDatabaseURL(ctx context.Context, tenantID string) (string, error) {
	return controlplane.LoadDatabaseURL(ctx, q.db, q.cfg.EncryptionKey, tenantID)
}

func (q *Queue) setTenantMigrationState(ctx context.Context, tenantID, status string) error {
	return q.setTenantMigrationStateWithReset(ctx, tenantID, status, false)
}

func (q *Queue) setTenantMigrationResetState(ctx context.Context, tenantID, status string) error {
	return q.setTenantMigrationStateWithReset(ctx, tenantID, status, true)
}

func (q *Queue) setTenantMigrationStateWithReset(ctx context.Context, tenantID, status string, reset bool) error {
	return q.db.Super(ctx, func(tx pgx.Tx) error {
		resetGeneration := ""
		if reset {
			resetGeneration = database.CurrentBootstrapVersion
		}
		if _, err := tx.Exec(ctx, `select
set_config('go_storage.tenant_migration_generation',$1,true),
set_config('go_storage.tenant_migration_reset',$2,true)`, database.CurrentBootstrapVersion, resetGeneration); err != nil {
			return err
		}
		var storedVersion, storedStatus, storedTarget string
		err := tx.QueryRow(ctx, `
update public.tenants
set migrations_version=case when $3='COMPLETED' then $2 else migrations_version end,
    migrations_status=$3
where id=$1
returning coalesce(migrations_version,''),coalesce(migrations_status,''),migrations_target_version`,
			tenantID, database.CurrentBootstrapVersion, status).Scan(&storedVersion, &storedStatus, &storedTarget)
		if err != nil {
			return err
		}
		if storedStatus != status || storedTarget != database.CurrentBootstrapVersion ||
			(status == "COMPLETED" && storedVersion != database.CurrentBootstrapVersion) {
			return fmt.Errorf("tenant migration state write was rejected: stored version=%q status=%q target=%q",
				storedVersion, storedStatus, storedTarget)
		}
		return nil
	})
}

func (q *Queue) deliverWebhook(ctx context.Context, payload webhookJob) error {
	if q.cfg.WebhookURL == "" {
		return nil
	}
	disabled, err := q.webhookDisabled(ctx, payload)
	if err != nil {
		return err
	}
	if disabled {
		return nil
	}
	body, err := json.Marshal(struct {
		Type   string       `json:"type"`
		Event  webhookEvent `json:"event"`
		SentAt time.Time    `json:"sentAt"`
		Tenant any          `json:"tenant"`
	}{Type: "Webhook", Event: payload.Event, SentAt: time.Now().UTC(), Tenant: payload.Tenant})
	if err != nil {
		return err
	}
	requestCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, q.cfg.WebhookURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if q.cfg.WebhookAPIKey != "" {
		req.Header.Set("Authorization", "Bearer "+q.cfg.WebhookAPIKey)
	}
	response, err := (&http.Client{}).Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", response.StatusCode)
	}
	return nil
}

func (q *Queue) webhookDisabled(ctx context.Context, payload webhookJob) (bool, error) {
	disabledEvents := q.cfg.TenantDisableEvents
	if q.cfg.MultiTenant && disabledEvents == nil {
		var err error
		disabledEvents, err = controlplane.LoadDisabledEvents(ctx, q.db, payload.Tenant.Ref)
		if err != nil {
			return false, fmt.Errorf("load disabled webhook events: %w", err)
		}
	}
	if len(disabledEvents) == 0 {
		return false, nil
	}
	typeKey := "Webhook:" + payload.Event.Type
	bucket, _ := payload.Event.Payload["bucketId"].(string)
	name, _ := payload.Event.Payload["name"].(string)
	objectKey := typeKey + ":" + bucket + "/" + name
	for _, disabled := range disabledEvents {
		if disabled == typeKey || disabled == objectKey {
			return true, nil
		}
	}
	return false, nil
}
