// Package queue provides the durable lifecycle queue used by the Go runtime.
// It intentionally uses PostgreSQL transactions and SKIP LOCKED claiming so
// API and worker processes can be independently scaled without double work.
package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

const (
	WebhookQueueName                    = "webhooks"
	TenantMigrationQueueName            = "tenants-migrations-v2"
	TenantMigrationPayloadVersion       = "v1"
	MoveJobsQueueName                   = "move-jobs"
	ObjectAdminDeleteQueueName          = "object:admin:delete"
	ObjectAdminDeleteAllBeforeQueueName = "object:admin:delete-all-before"
	BackupObjectQueueName               = "backup-object"
	JWKCreateQueueName                  = "tenants-jwks-create-v2"
	JWKRollQueueName                    = "tenants-jwks-roll-url-signing-key-v1"
	TenantMigrationResetQueueName       = "tenants-migrations-reset-v2"
	DeleteIcebergResourcesQueueName     = "delete-iceberg-resources"
	ReconcileIcebergCatalogQueueName    = "reconcile-iceberg-catalog"
	SyncIcebergCatalogIDsQueueName      = "sync-iceberg-catalog-ids"
	BlobDeleteQueueName                 = "go-storage:blob:delete"
)

type Queue struct {
	// db is the Storage metadata/control-plane database. queueDB is the
	// pg-boss database selected by PG_QUEUE_CONNECTION_URL. They are the same
	// pool in the default configuration, which preserves transactional outbox
	// writes.
	db              *database.Pool
	queueDB         *database.Pool
	externalQueue   bool
	cfg             config.Config
	tenantDataPlane bool
	tenantID        string
}

type Job struct {
	ID           uuid.UUID
	Name         string
	Data         json.RawMessage
	StartedOn    time.Time
	RetryLimit   int
	RetryCount   int
	RetryDelay   int
	RetryBackoff bool
	DeadLetter   string
}

type webhookEvent struct {
	Version   string         `json:"$version"`
	Type      string         `json:"type"`
	Region    string         `json:"region"`
	Payload   map[string]any `json:"payload"`
	ApplyTime int64          `json:"applyTime"`
}

type webhookJob struct {
	Event  webhookEvent `json:"event"`
	Tenant struct {
		Ref  string `json:"ref"`
		Host string `json:"host"`
	} `json:"tenant"`
}

// tenantMigrationJob matches the durable portion of the upstream
// RunMigrationsOnTenants event. Keeping the queue name, payload version and
// singleton key stable permits Admin tooling to inspect a Go-created job with
// the same identifiers it uses for the TypeScript service.
type tenantMigrationJob struct {
	Version       string `json:"$version"`
	TenantID      string `json:"tenantId"`
	UpToMigration string `json:"upToMigration,omitempty"`
	Tenant        struct {
		Ref  string `json:"ref"`
		Host string `json:"host"`
	} `json:"tenant"`
}

// TenantMigrationEnqueueResult distinguishes a newly durable job from the two
// singleton-conflict cases. Callers with a periodic rescan may safely ignore a
// previous-generation blocker; explicit one-shot Admin requests must surface
// that blocker instead of claiming the current generation was scheduled.
type TenantMigrationEnqueueResult string

const (
	TenantMigrationEnqueueDisabled         TenantMigrationEnqueueResult = "disabled"
	TenantMigrationEnqueueInserted         TenantMigrationEnqueueResult = "inserted"
	TenantMigrationEnqueueAlreadyScheduled TenantMigrationEnqueueResult = "already_scheduled"
	TenantMigrationEnqueueBlocked          TenantMigrationEnqueueResult = "blocked"
)

type moveJobsJob struct {
	FromQueue                   string `json:"fromQueue"`
	ToQueue                     string `json:"toQueue"`
	DeleteJobsFromOriginalQueue bool   `json:"deleteJobsFromOriginalQueue"`
}

type jwksJob struct {
	TenantID string `json:"tenantId"`
	KeyType  string `json:"keyType,omitempty"`
	Tenant   struct {
		Ref string `json:"ref"`
	} `json:"tenant"`
}

type tenantMigrationResetJob struct {
	Version        string `json:"$version"`
	TenantID       string `json:"tenantId"`
	UntilMigration string `json:"untilMigration"`
	Tenant         struct {
		Ref string `json:"ref"`
	} `json:"tenant"`
}

func New(db *database.Pool, cfg config.Config) *Queue {
	return &Queue{db: db, queueDB: db, cfg: cfg}
}

// NewWithQueueDatabase separates control/metadata queries from pg-boss
// persistence. A distinct pool means cross-database atomic commits are not
// possible, so transactional sink methods deliberately fall back to explicit
// post-commit enqueue calls in the storage service.
func NewWithQueueDatabase(db, queueDB *database.Pool, cfg config.Config) *Queue {
	if queueDB == nil {
		queueDB = db
	}
	return &Queue{db: db, queueDB: queueDB, externalQueue: queueDB != db, cfg: cfg}
}

func (q *Queue) UsesExternalDatabase() bool { return q != nil && q.externalQueue }

func (q *Queue) BulkDeleteLifecycleEnabled() bool {
	return q != nil && q.cfg.WebhookURL != ""
}

// EnqueueLifecycle satisfies storage.LifecycleEventSink. With queueing off it
// synchronously delivers a configured webhook, matching Storage's fallback
// behaviour; with queueing on it persists the event before returning.
func (q *Queue) EnqueueLifecycle(ctx context.Context, event storage.LifecycleEvent) error {
	if q.cfg.WebhookURL == "" {
		return nil
	}
	job := q.lifecycleJob(event)
	if !q.cfg.PGQueueEnabled {
		return q.deliverWebhook(ctx, job)
	}
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return q.enqueue(ctx, WebhookQueueName, raw, "")
}

// EnqueueTenantMigration schedules one bootstrap migration per tenant. The
// partial singleton index protects an active or pending migration from being
// duplicated across Admin requests and worker processes.
func (q *Queue) EnqueueTenantMigration(ctx context.Context, tenantID, upToMigration string) error {
	_, err := q.EnqueueTenantMigrationWithResult(ctx, tenantID, upToMigration)
	return err
}

func (q *Queue) EnqueueTenantMigrationWithResult(ctx context.Context, tenantID, upToMigration string) (TenantMigrationEnqueueResult, error) {
	if tenantID == "" {
		return "", fmt.Errorf("tenant id is required")
	}
	if upToMigration != database.CurrentBootstrapVersion {
		return "", fmt.Errorf("unsupported migration %q: only %q is available", upToMigration, database.CurrentBootstrapVersion)
	}
	if !q.cfg.PGQueueEnabled {
		return TenantMigrationEnqueueDisabled, nil
	}
	job := tenantMigrationJob{Version: TenantMigrationPayloadVersion, TenantID: tenantID, UpToMigration: upToMigration}
	job.Tenant.Ref = tenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return "", err
	}
	return q.enqueueTenantGenerationJobWithResult(ctx, TenantMigrationQueueName, raw,
		"migrations_"+tenantID, "upToMigration", upToMigration, tenantID)
}

func (q *Queue) EnqueueTenantMigrationReset(ctx context.Context, tenantID, untilMigration string) error {
	_, err := q.EnqueueTenantMigrationResetWithResult(ctx, tenantID, untilMigration)
	return err
}

func (q *Queue) EnqueueTenantMigrationResetWithResult(ctx context.Context, tenantID, untilMigration string) (TenantMigrationEnqueueResult, error) {
	if tenantID == "" || untilMigration == "" {
		return "", fmt.Errorf("tenant id and migration are required")
	}
	if untilMigration != database.CurrentBootstrapVersion {
		return "", fmt.Errorf("unsupported migration %q: only %q is available", untilMigration, database.CurrentBootstrapVersion)
	}
	if !q.cfg.PGQueueEnabled {
		return TenantMigrationEnqueueDisabled, q.resetTenantMigration(ctx, tenantID, untilMigration)
	}
	job := tenantMigrationResetJob{Version: TenantMigrationPayloadVersion, TenantID: tenantID, UntilMigration: untilMigration}
	job.Tenant.Ref = tenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return "", err
	}
	return q.enqueueTenantGenerationJobWithResult(ctx, TenantMigrationResetQueueName, raw,
		tenantID, "untilMigration", untilMigration, tenantID)
}

func (q *Queue) enqueueTenantGenerationJobWithResult(
	ctx context.Context,
	name string,
	raw []byte,
	singletonKey, targetField, target, tenantID string,
) (TenantMigrationEnqueueResult, error) {
	var result TenantMigrationEnqueueResult
	err := q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		// A terminal exactly-once transition archives the blocker in the same
		// transaction. If it races the first conflict, retry once in this fresh
		// statement snapshot before treating the queue as inconsistent.
		for attempt := 0; attempt < 2; attempt++ {
			inserted, err := q.enqueueTxResult(ctx, tx, name, raw, singletonKey, 3, 10, "exactly_once")
			if err != nil {
				return err
			}
			if inserted {
				result = TenantMigrationEnqueueInserted
				return nil
			}

			var payloadVersion, payloadTarget, payloadTenantID, payloadTenantRef string
			err = tx.QueryRow(ctx, `select
  coalesce(data->>'$version',''),coalesce(data->>$3,''),
  coalesce(data->>'tenantId',''),coalesce(data->'tenant'->>'ref','')
from pgboss_v10.job
where name=$1 and singleton_key=$2 and policy='exactly_once'
  and state in ('created','retry','active')
order by created_on,id
limit 1`, name, singletonKey, targetField).Scan(
				&payloadVersion, &payloadTarget, &payloadTenantID, &payloadTenantRef,
			)
			if err == pgx.ErrNoRows {
				continue
			}
			if err != nil {
				return err
			}
			if payloadVersion == TenantMigrationPayloadVersion && payloadTarget == target &&
				payloadTenantID == tenantID && payloadTenantRef == tenantID {
				result = TenantMigrationEnqueueAlreadyScheduled
			} else {
				result = TenantMigrationEnqueueBlocked
			}
			return nil
		}
		return fmt.Errorf("tenant migration singleton conflict disappeared before it could be inspected")
	})
	return result, err
}

func (q *Queue) EnqueueMoveJobs(ctx context.Context, fromQueue, toQueue string, deleteOriginal bool) error {
	if !q.cfg.PGQueueEnabled {
		return nil
	}
	raw, err := json.Marshal(moveJobsJob{FromQueue: fromQueue, ToQueue: toQueue, DeleteJobsFromOriginalQueue: deleteOriginal})
	if err != nil {
		return err
	}
	return q.enqueueWithOptions(ctx, MoveJobsQueueName, raw, "move_"+fromQueue+"_to_"+toQueue, 3, 10)
}

// EnqueueBackupObject mirrors native BackupObjectEvent. Physical orphan
// cleanup must first durably schedule a copy under __internal and may delete
// the source only after that copy succeeds.
func (q *Queue) EnqueueBackupObject(ctx context.Context, tenantID, bucketID, name, version string, size int64, deleteOriginal bool) error {
	if !q.cfg.PGQueueEnabled {
		return fmt.Errorf("backup-object requires PG_QUEUE_ENABLE")
	}
	if !validQueueNamespaceComponent(tenantID) || !validQueueNamespaceComponent(bucketID) ||
		storage.ValidateObjectName(name) != nil || !validQueueNamespaceComponent(version) || size < 0 {
		return fmt.Errorf("invalid backup object payload")
	}
	job := backupObjectJob{Name: name, BucketID: bucketID, Version: version, Size: size, DeleteOriginal: deleteOriginal}
	job.Tenant.Ref = tenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	singletonKey := tenantID + "/" + bucketID + "/" + name + "/" + version
	return q.enqueueWithPolicy(ctx, BackupObjectQueueName, raw, singletonKey, 5, 10, "singleton")
}

// EnqueueJWKCreate and EnqueueJWKRoll retain the upstream queue names and
// exactly-once singleton keys, so an original pg-boss producer and this worker
// can safely share the control database.
func (q *Queue) EnqueueJWKCreate(ctx context.Context, tenantID string) error {
	keyType, err := jwks.NormalizeURLSigningJWKType(q.cfg.URLSigningJWKType)
	if err != nil {
		return err
	}
	if !q.cfg.PGQueueEnabled {
		_, _, err := jwks.EnsureURLSigningKeyWithType(ctx, q.db, tenantID, q.cfg.EncryptionKey, keyType)
		return err
	}
	return q.enqueueJWK(ctx, JWKCreateQueueName, tenantID, tenantID, keyType)
}

func (q *Queue) EnqueueJWKRoll(ctx context.Context, tenantID string) error {
	keyType, err := jwks.NormalizeURLSigningJWKType(q.cfg.URLSigningJWKType)
	if err != nil {
		return err
	}
	if !q.cfg.PGQueueEnabled {
		_, _, err := jwks.RollURLSigningKeyWithType(ctx, q.db, tenantID, q.cfg.EncryptionKey, keyType)
		return err
	}
	return q.enqueueJWK(ctx, JWKRollQueueName, tenantID, "jwks_roll_url_signing_key_"+tenantID, keyType)
}

func (q *Queue) enqueueJWK(ctx context.Context, name, tenantID, singletonKey, keyType string) error {
	if tenantID == "" {
		return fmt.Errorf("tenant id is required")
	}
	job := jwksJob{TenantID: tenantID, KeyType: keyType}
	job.Tenant.Ref = tenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return err
	}
	return q.enqueueWithOptions(ctx, name, raw, singletonKey, 3, 10)
}

// EnqueueLifecycleTx persists an event in the metadata transaction that made
// the bucket/object change. It is intentionally optional at the storage layer:
// queue-disabled deployments retain the synchronous post-commit fallback.
func (q *Queue) EnqueueLifecycleTx(ctx context.Context, tx pgx.Tx, event storage.LifecycleEvent) (bool, error) {
	if q.cfg.WebhookURL == "" {
		return true, nil
	}
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if q.externalQueue {
		return false, nil
	}
	raw, err := json.Marshal(q.lifecycleJob(event))
	if err != nil {
		return false, err
	}
	return true, q.enqueueTx(ctx, tx, WebhookQueueName, raw, "", q.cfg.PGQueueRetryLimit, 0, "standard")
}

// EnqueueObjectDeleteTx persists physical version cleanup independently of
// webhook configuration. The job shares the native object:admin:delete name
// and payload so Go and TypeScript workers can drain it during rollout.
func (q *Queue) EnqueueObjectDeleteTx(ctx context.Context, tx pgx.Tx, event storage.ObjectDeleteEvent) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if tx == nil || !validQueueNamespaceComponent(event.TenantID) || !validQueueNamespaceComponent(event.BucketID) ||
		storage.ValidateObjectName(event.Name) != nil || event.Version == "" {
		return false, fmt.Errorf("invalid object delete event")
	}
	if q.externalQueue {
		return false, nil
	}
	job := objectAdminDeleteJob{Name: event.Name, BucketID: event.BucketID, Version: event.Version}
	job.Tenant.Ref = event.TenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return false, err
	}
	return true, q.enqueueTx(ctx, tx, ObjectAdminDeleteQueueName, raw, "", q.cfg.PGQueueRetryLimit, 10, "standard")
}

// EnqueueObjectDelete is the post-commit path used with a dedicated queue
// database. A failure is returned to the request and the old blob is retained;
// it must never be confused with, or delete, the newly committed version.
func (q *Queue) EnqueueObjectDelete(ctx context.Context, event storage.ObjectDeleteEvent) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if !validQueueNamespaceComponent(event.TenantID) || !validQueueNamespaceComponent(event.BucketID) ||
		storage.ValidateObjectName(event.Name) != nil || event.Version == "" {
		return false, fmt.Errorf("invalid object delete event")
	}
	job := objectAdminDeleteJob{Name: event.Name, BucketID: event.BucketID, Version: event.Version}
	job.Tenant.Ref = event.TenantID
	raw, err := json.Marshal(job)
	if err != nil {
		return false, err
	}
	if err := q.enqueueWithPolicy(ctx, ObjectAdminDeleteQueueName, raw, "", q.cfg.PGQueueRetryLimit, 10, "standard"); err != nil {
		return false, err
	}
	return true, nil
}

// EnqueueBulkDeleteTx writes every physical cleanup and lifecycle job for one
// metadata batch into that same transaction. When pg-boss uses an external
// database it deliberately returns false so Storage crosses the commit
// boundary explicitly instead of accidentally using a tenant transaction as
// a queue transaction.
func (q *Queue) EnqueueBulkDeleteTx(ctx context.Context, tx pgx.Tx, tenantID string, objects []storage.Object) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if tx == nil {
		return false, fmt.Errorf("invalid bulk delete transaction")
	}
	if err := validateBulkDelete(tenantID, objects); err != nil {
		return false, err
	}
	if q.externalQueue {
		return false, nil
	}
	if err := q.enqueueBulkDeleteJobsTx(ctx, tx, tenantID, objects); err != nil {
		return false, err
	}
	return true, nil
}

// EnqueueBulkDelete is the post-commit external-queue path. One queueDB
// transaction covers the full metadata batch, so failure cannot leave an
// unreported half-enqueued cleanup/webhook set.
func (q *Queue) EnqueueBulkDelete(ctx context.Context, tenantID string, objects []storage.Object) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if err := validateBulkDelete(tenantID, objects); err != nil {
		return false, err
	}
	if err := q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		return q.enqueueBulkDeleteJobsTx(ctx, tx, tenantID, objects)
	}); err != nil {
		return false, err
	}
	return true, nil
}

func (q *Queue) enqueueBulkDeleteJobsTx(ctx context.Context, tx pgx.Tx, tenantID string, objects []storage.Object) error {
	if err := ensureQueueTxWithRetention(ctx, tx, ObjectAdminDeleteQueueName+"-dead-letter", "standard", 0, "", q.queueRetentionDays()); err != nil {
		return err
	}
	if err := ensureQueueTxWithRetention(ctx, tx, ObjectAdminDeleteQueueName, "standard", q.cfg.PGQueueRetryLimit, ObjectAdminDeleteQueueName+"-dead-letter", q.queueRetentionDays()); err != nil {
		return err
	}
	if q.cfg.WebhookURL != "" {
		if err := ensureQueueTxWithRetention(ctx, tx, WebhookQueueName+"-dead-letter", "standard", 0, "", q.queueRetentionDays()); err != nil {
			return err
		}
		if err := ensureQueueTxWithRetention(ctx, tx, WebhookQueueName, "standard", q.cfg.PGQueueRetryLimit, WebhookQueueName+"-dead-letter", q.queueRetentionDays()); err != nil {
			return err
		}
	}

	batch := &pgx.Batch{}
	for _, object := range objects {
		deleteJob := objectAdminDeleteJob{Name: object.Name, BucketID: object.BucketID, Version: object.Version}
		deleteJob.Tenant.Ref = tenantID
		rawDelete, err := json.Marshal(deleteJob)
		if err != nil {
			return err
		}
		batch.Queue(queueJobInsertSQL, uuid.New(), ObjectAdminDeleteQueueName, rawDelete, 10, q.cfg.PGQueueRetryLimit, "", ObjectAdminDeleteQueueName+"-dead-letter", "standard", q.queueRetentionDays())

		if q.cfg.WebhookURL == "" {
			continue
		}
		rawLifecycle, err := json.Marshal(q.lifecycleJob(storage.LifecycleEvent{
			Type:     "ObjectRemoved:Delete",
			TenantID: tenantID,
			BucketID: object.BucketID,
			Name:     object.Name,
			Version:  object.Version,
			Metadata: object.Metadata,
		}))
		if err != nil {
			return err
		}
		batch.Queue(queueJobInsertSQL, uuid.New(), WebhookQueueName, rawLifecycle, 0, q.cfg.PGQueueRetryLimit, "", WebhookQueueName+"-dead-letter", "standard", q.queueRetentionDays())
	}
	results := tx.SendBatch(ctx, batch)
	for range batch.Len() {
		if _, err := results.Exec(); err != nil {
			_ = results.Close()
			return err
		}
	}
	return results.Close()
}

func validateBulkDelete(tenantID string, objects []storage.Object) error {
	if !validQueueNamespaceComponent(tenantID) || len(objects) == 0 {
		return fmt.Errorf("invalid bulk delete event")
	}
	if len(objects) > storage.MaxObjectsPerDeleteBatch {
		return fmt.Errorf("bulk delete event exceeds %d objects", storage.MaxObjectsPerDeleteBatch)
	}
	for _, object := range objects {
		if !validQueueNamespaceComponent(object.BucketID) || storage.ValidateObjectName(object.Name) != nil {
			return fmt.Errorf("invalid bulk delete event")
		}
	}
	return nil
}

func (q *Queue) EnqueueBlobDeleteTx(ctx context.Context, tx pgx.Tx, event storage.BlobDeleteEvent) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	prefix := event.TenantID + "/__tus/"
	if tx == nil || !validQueueNamespaceComponent(event.TenantID) || !strings.HasPrefix(event.Key, prefix) || strings.Contains(event.Key, "../") {
		return false, fmt.Errorf("invalid staging blob delete event")
	}
	if q.externalQueue {
		return false, nil
	}
	raw, err := json.Marshal(blobDeleteJob{TenantID: event.TenantID, Key: event.Key})
	if err != nil {
		return false, err
	}
	return true, q.enqueueTx(ctx, tx, BlobDeleteQueueName, raw, "", q.cfg.PGQueueRetryLimit, 10, "standard")
}

func (q *Queue) EnqueueBlobDelete(ctx context.Context, event storage.BlobDeleteEvent) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	prefix := event.TenantID + "/__tus/"
	if !validQueueNamespaceComponent(event.TenantID) || !strings.HasPrefix(event.Key, prefix) || strings.Contains(event.Key, "../") {
		return false, fmt.Errorf("invalid staging blob delete event")
	}
	raw, err := json.Marshal(blobDeleteJob{TenantID: event.TenantID, Key: event.Key})
	if err != nil {
		return false, err
	}
	if err := q.enqueueWithPolicy(ctx, BlobDeleteQueueName, raw, "", q.cfg.PGQueueRetryLimit, 10, "standard"); err != nil {
		return false, err
	}
	return true, nil
}

func (q *Queue) lifecycleJob(event storage.LifecycleEvent) webhookJob {
	payload := map[string]any{
		"bucketId":   event.BucketID,
		"name":       event.Name,
		"version":    event.Version,
		"metadata":   event.Metadata,
		"uploadType": event.UploadType,
		"tenant":     map[string]string{"ref": event.TenantID, "host": ""},
	}
	if event.BucketName != "" {
		payload["bucketName"] = event.BucketName
	}
	if event.BucketType != "" {
		payload["type"] = event.BucketType
	}
	if event.OldObject != nil {
		payload["oldObject"] = event.OldObject
	}
	job := webhookJob{Event: webhookEvent{Version: "v1", Type: event.Type, Region: q.cfg.StorageS3Region, Payload: payload, ApplyTime: time.Now().UnixMilli()}}
	job.Tenant.Ref = event.TenantID
	return job
}

func (q *Queue) enqueue(ctx context.Context, name string, data []byte, singletonKey string) error {
	return q.enqueueWithOptions(ctx, name, data, singletonKey, q.cfg.PGQueueRetryLimit, 0)
}

func (q *Queue) enqueueWithOptions(ctx context.Context, name string, data []byte, singletonKey string, retryLimit, priority int) error {
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		policy := "standard"
		if singletonKey != "" {
			policy = "exactly_once"
		}
		return q.enqueueTx(ctx, tx, name, data, singletonKey, retryLimit, priority, policy)
	})
}

// enqueueWithPolicy is used by workers whose upstream queue deliberately uses
// the standard policy together with a singleton key. In particular, a running
// delete-all-before job must be able to schedule its next batch with the same
// key; exactly_once would permanently conflict with the completed predecessor.
func (q *Queue) enqueueWithPolicy(ctx context.Context, name string, data []byte, singletonKey string, retryLimit, priority int, policy string) error {
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		return q.enqueueTx(ctx, tx, name, data, singletonKey, retryLimit, priority, policy)
	})
}

func (q *Queue) enqueueTx(ctx context.Context, tx pgx.Tx, name string, data []byte, singletonKey string, retryLimit, priority int, policy string) error {
	_, err := q.enqueueTxResult(ctx, tx, name, data, singletonKey, retryLimit, priority, policy)
	return err
}

func (q *Queue) enqueueTxResult(ctx context.Context, tx pgx.Tx, name string, data []byte, singletonKey string, retryLimit, priority int, policy string) (bool, error) {
	deadLetter := name + "-dead-letter"
	if err := ensureQueueTxWithRetention(ctx, tx, deadLetter, "standard", 0, "", q.queueRetentionDays()); err != nil {
		return false, err
	}
	if err := ensureQueueTxWithRetention(ctx, tx, name, policy, retryLimit, deadLetter, q.queueRetentionDays()); err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx, queueJobInsertSQL, uuid.New(), name, data, priority, retryLimit, singletonKey, deadLetter, policy, q.queueRetentionDays())
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

const queueJobInsertSQL = `
insert into pgboss_v10.job(id,name,data,priority,retry_limit,retry_delay,retry_backoff,singleton_key,dead_letter,policy,expire_in,keep_until)
values($1,$2,$3,$4,$5,1,true,nullif($6,''),$7,$8,interval '23 hours',now()+($9::integer*interval '1 day'))
on conflict do nothing`

func ensureQueueTx(ctx context.Context, tx pgx.Tx, name, policy string, retryLimit int, deadLetter string) error {
	return ensureQueueTxWithRetention(ctx, tx, name, policy, retryLimit, deadLetter, config.DefaultPGQueueRetentionDays)
}

func ensureQueueTxWithRetention(ctx context.Context, tx pgx.Tx, name, policy string, retryLimit int, deadLetter string, retentionDays int) error {
	if retentionDays < 1 {
		retentionDays = config.DefaultPGQueueRetentionDays
	}
	optionsMap := map[string]any{
		"policy":           policy,
		"retryLimit":       retryLimit,
		"retryDelay":       1,
		"retryBackoff":     true,
		"expireInSeconds":  23 * 60 * 60,
		"retentionMinutes": retentionDays * 24 * 60,
	}
	if deadLetter != "" {
		optionsMap["deadLetter"] = deadLetter
	}
	options, err := json.Marshal(optionsMap)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "select pgboss_v10.create_queue($1,$2::json)", name, options)
	return err
}

func (q *Queue) queueRetentionDays() int {
	if q != nil && q.cfg.PGQueueRetentionDays > 0 {
		return q.cfg.PGQueueRetentionDays
	}
	return config.DefaultPGQueueRetentionDays
}

func (q *Queue) claim(ctx context.Context, limit int) ([]Job, error) {
	if limit < 1 {
		limit = 1
	}
	jobs := []Job{}
	err := q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		if _, err := recoverExpiredActiveTx(ctx, tx, []string{
			WebhookQueueName, TenantMigrationQueueName, TenantMigrationResetQueueName,
			MoveJobsQueueName, ObjectAdminDeleteQueueName, ObjectAdminDeleteAllBeforeQueueName,
			BackupObjectQueueName, JWKCreateQueueName, JWKRollQueueName,
			DeleteIcebergResourcesQueueName, ReconcileIcebergCatalogQueueName,
			SyncIcebergCatalogIDsQueueName, BlobDeleteQueueName,
		}, max(limit*4, 64)); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `
with candidates as (
  select name,id from pgboss_v10.job
  where state in ('created','retry') and start_after <= clock_timestamp()
    and name in ('webhooks','tenants-migrations-v2','tenants-migrations-reset-v2','move-jobs','object:admin:delete','object:admin:delete-all-before','backup-object','tenants-jwks-create-v2','tenants-jwks-roll-url-signing-key-v1','delete-iceberg-resources','reconcile-iceberg-catalog','sync-iceberg-catalog-ids','go-storage:blob:delete')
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

// recoverExpiredActiveTx supplies the pg-boss maintenance step that a native
// pg-boss supervisor normally performs. A worker can die after claiming a job
// but before completing/failing it; once expire_in elapses, this moves that
// abandoned attempt back to retry or to its terminal failed/dead-letter state.
// Row locks plus SKIP LOCKED make the operation safe across worker replicas.
func recoverExpiredActiveTx(ctx context.Context, tx pgx.Tx, names []string, limit int) (int, error) {
	if len(names) == 0 || limit < 1 {
		return 0, nil
	}
	rows, err := tx.Query(ctx, `
select id,name,data,retry_limit,retry_count,retry_delay,retry_backoff,
       coalesce(dead_letter,'')
from pgboss_v10.job
where state='active'
  and name=any($1::text[])
  and coalesce(started_on,created_on)+expire_in <= clock_timestamp()
order by coalesce(started_on,created_on),created_on,id
for update skip locked
limit $2`, names, limit)
	if err != nil {
		return 0, err
	}
	expired := make([]Job, 0, limit)
	for rows.Next() {
		var job Job
		if err := rows.Scan(&job.ID, &job.Name, &job.Data, &job.RetryLimit, &job.RetryCount,
			&job.RetryDelay, &job.RetryBackoff, &job.DeadLetter); err != nil {
			rows.Close()
			return 0, err
		}
		expired = append(expired, job)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()

	output, err := json.Marshal(map[string]any{"value": map[string]string{"message": "job lease expired before completion"}})
	if err != nil {
		return 0, err
	}
	recovered := 0
	for _, job := range expired {
		state := "retry"
		delay := jobRetryDelay(job)
		if job.RetryCount >= job.RetryLimit {
			state = "failed"
			delay = 0
		}
		// Materialize the source and create its dead-letter copy in the same
		// statement that performs the terminal transition. An exactly_once
		// partition has an AFTER UPDATE trigger that immediately moves a failed
		// row to archive, so a follow-up SELECT from job would be too late.
		command, err := tx.Exec(ctx, `
with source as materialized (
  select name,id,data,retry_limit,keep_until,dead_letter
  from pgboss_v10.job
  where name=$1 and id=$2 and state='active'
  for update
), dead_letter_job as (
  insert into pgboss_v10.job(name,data,output,retry_limit,keep_until,policy)
  select dead_letter,data,$5::jsonb,retry_limit,keep_until,'standard'
  from source
  where $3::text='failed' and dead_letter is not null and dead_letter<>name
  on conflict do nothing
)
update pgboss_v10.job job
set state=$3::pgboss_v10.job_state,
    start_after=clock_timestamp()+$4::interval,
    completed_on=case when $3::text='failed' then clock_timestamp() else null end,
    output=$5::jsonb
from source
where job.name=source.name and job.id=source.id`, job.Name, job.ID, state, delay.String(), output)
		if err != nil {
			return recovered, err
		}
		if command.RowsAffected() != 1 {
			continue
		}
		recovered++
	}
	return recovered, nil
}

func (q *Queue) complete(ctx context.Context, job Job) error {
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `update pgboss_v10.job
			set state='completed',completed_on=clock_timestamp()
			where name=$1 and id=$2 and state='active' and started_on=$3`, job.Name, job.ID, job.StartedOn)
		return err
	})
}

func (q *Queue) fail(ctx context.Context, job Job, cause error) error {
	delay := jobRetryDelay(job)
	state := "retry"
	if job.RetryCount >= job.RetryLimit {
		state = "failed"
		delay = 0
	}
	output, err := json.Marshal(map[string]any{"value": map[string]string{"message": queueFailureMessage(cause)}})
	if err != nil {
		return err
	}
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		command, err := tx.Exec(ctx, `
with source as materialized (
  select name,id,data,retry_limit,keep_until,dead_letter
  from pgboss_v10.job
  where name=$1 and id=$2 and state='active' and started_on=$3
  for update
), dead_letter_job as (
  insert into pgboss_v10.job(name,data,output,retry_limit,keep_until,policy)
  select dead_letter,data,$6::jsonb,retry_limit,keep_until,'standard'
  from source
  where $4::text='failed' and dead_letter is not null and dead_letter<>name
  on conflict do nothing
)
update pgboss_v10.job job
set state=$4::pgboss_v10.job_state,
    start_after=clock_timestamp()+$5::interval,
    completed_on=case when $4::text='failed' then clock_timestamp() else null end,
    output=$6::jsonb
from source
where job.name=source.name and job.id=source.id`,
			job.Name, job.ID, job.StartedOn, state, delay.String(), output)
		if err != nil {
			return err
		}
		_ = command.RowsAffected() // A stale worker is deliberately a no-op.
		return nil
	})
}

// PostgreSQL jsonb cannot represent U+0000 even when encoding/json escapes it
// as \u0000. Errors may legitimately include binary composite keys (Iceberg's
// reconciliation keys are one example), so make every failure payload safe at
// the queue boundary. Bounding the message also prevents one dependency error
// from bloating the hot pg-boss partition or its dead-letter copy.
func queueFailureMessage(cause error) string {
	if cause == nil {
		return "job failed"
	}
	message := strings.ToValidUTF8(cause.Error(), "�")
	message = strings.ReplaceAll(message, "\x00", `\x00`)
	const maxRunes = 8192
	runes := []rune(message)
	if len(runes) > maxRunes {
		message = string(runes[:maxRunes]) + "…"
	}
	return message
}

func jobRetryDelay(job Job) time.Duration {
	delaySeconds := max(job.RetryDelay, 0)
	if job.RetryBackoff {
		delaySeconds *= 1 << min(job.RetryCount, 8)
	}
	return time.Second * time.Duration(delaySeconds)
}

// Drain handles at most limit ready jobs. A worker can call this in a loop or
// on a ticker; concurrent workers safely divide jobs using SKIP LOCKED.
func (q *Queue) Drain(ctx context.Context, limit int) (int, error) {
	jobs, err := q.claim(ctx, limit)
	if err != nil {
		return 0, err
	}
	for _, job := range jobs {
		if err := q.handle(ctx, job); err != nil {
			if failErr := q.fail(ctx, job, err); failErr != nil {
				return len(jobs), fmt.Errorf("handle job %s: %v (mark failed: %w)", job.ID, err, failErr)
			}
			continue
		}
		if err := q.complete(ctx, job); err != nil {
			return len(jobs), err
		}
	}
	return len(jobs), nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
