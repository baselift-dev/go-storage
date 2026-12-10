package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
	icebergcoord "github.com/zhangjunzhao/go-storage/internal/iceberg"
)

type icebergJobTenant struct {
	Ref  string `json:"ref"`
	Host string `json:"host"`
}

type icebergFleetJob struct {
	Version string           `json:"$version,omitempty"`
	Tenant  icebergJobTenant `json:"tenant"`
}

type deleteIcebergResourcesJob struct {
	Version   string           `json:"$version,omitempty"`
	CatalogID string           `json:"catalogId"`
	Tenant    icebergJobTenant `json:"tenant"`
}

const (
	icebergJobRetryLimit       = 3
	icebergJobRetryDelay       = 5
	icebergJobPriority         = 10
	icebergJobExpireHours      = 2
	icebergJobSingletonSeconds = 12 * 60 * 60
)

func newDeleteIcebergResourcesJob(tenantID, catalogID string) deleteIcebergResourcesJob {
	return deleteIcebergResourcesJob{
		Version:   "v1",
		CatalogID: catalogID,
		Tenant:    icebergJobTenant{Ref: tenantID},
	}
}

func newIcebergFleetJob() icebergFleetJob {
	return icebergFleetJob{Version: "v1", Tenant: icebergJobTenant{}}
}

// EnqueueDeleteIcebergResources uses the native queue name and singleton key.
// Unlike events that have a synchronous fallback, native marks this worker as
// allowSync=false. Refusing a disabled queue prevents a successful response
// from stranding a soft-deleted catalog without durable cleanup.
func (q *Queue) EnqueueDeleteIcebergResources(ctx context.Context, tenantID, catalogID string) error {
	payload := newDeleteIcebergResourcesJob(tenantID, catalogID)
	if _, err := validateDeleteIcebergResourcesJob(payload, q.cfg.MultiTenant); err != nil {
		return err
	}
	if !q.cfg.PGQueueEnabled {
		return fmt.Errorf("%s requires PG_QUEUE_ENABLE=true", DeleteIcebergResourcesQueueName)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return q.enqueueIcebergJob(ctx, DeleteIcebergResourcesQueueName, raw, catalogID)
}

// EnqueueDeleteIcebergResourcesTx implements iceberg.DeletionQueue. Same-DB
// deployments commit the tombstone and pg-boss insert atomically; an external
// queue returns queued=false so the service uses the post-commit method.
func (q *Queue) EnqueueDeleteIcebergResourcesTx(ctx context.Context, tx pgx.Tx, tenantID, catalogID string) (bool, error) {
	payload := newDeleteIcebergResourcesJob(tenantID, catalogID)
	if _, err := validateDeleteIcebergResourcesJob(payload, q.cfg.MultiTenant); err != nil {
		return false, err
	}
	if !q.cfg.PGQueueEnabled {
		return false, fmt.Errorf("%s requires PG_QUEUE_ENABLE=true", DeleteIcebergResourcesQueueName)
	}
	if tx == nil {
		return false, errors.New("catalog deletion transaction is required")
	}
	if q.externalQueue {
		return false, nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	return true, enqueueIcebergJobTx(ctx, tx, DeleteIcebergResourcesQueueName, raw, catalogID, q.queueRetentionDays())
}

func (q *Queue) EnqueueReconcileIcebergCatalog(ctx context.Context) error {
	if !q.cfg.PGQueueEnabled {
		return fmt.Errorf("%s requires PG_QUEUE_ENABLE=true", ReconcileIcebergCatalogQueueName)
	}
	raw, err := json.Marshal(newIcebergFleetJob())
	if err != nil {
		return err
	}
	return q.enqueueIcebergJob(ctx, ReconcileIcebergCatalogQueueName, raw, "iceberg-reconcile-catalog")
}

func (q *Queue) EnqueueSyncIcebergCatalogIDs(ctx context.Context) error {
	if !q.cfg.PGQueueEnabled {
		return fmt.Errorf("%s requires PG_QUEUE_ENABLE=true", SyncIcebergCatalogIDsQueueName)
	}
	raw, err := json.Marshal(newIcebergFleetJob())
	if err != nil {
		return err
	}
	return q.enqueueIcebergJob(ctx, SyncIcebergCatalogIDsQueueName, raw, SyncIcebergCatalogIDsQueueName)
}

func (q *Queue) enqueueIcebergJob(ctx context.Context, name string, data []byte, singletonKey string) error {
	return q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		return enqueueIcebergJobTx(ctx, tx, name, data, singletonKey, q.queueRetentionDays())
	})
}

// enqueueIcebergJobTx mirrors the upstream Iceberg event send options: a
// two-hour execution timeout, twelve-hour singleton window, fixed five-second
// retries and priority ten. The generic queue path intentionally has different
// defaults, so these values live with the Iceberg contract.
func enqueueIcebergJobTx(ctx context.Context, tx pgx.Tx, name string, data []byte, singletonKey string, retentionDays int) error {
	if retentionDays < 1 {
		retentionDays = config.DefaultPGQueueRetentionDays
	}
	deadLetter := name + "-dead-letter"
	if err := ensureQueueTxWithRetention(ctx, tx, deadLetter, "standard", 0, "", retentionDays); err != nil {
		return err
	}
	if err := ensureIcebergQueueTx(ctx, tx, name, deadLetter, retentionDays); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
insert into pgboss_v10.job(
  id,name,data,priority,retry_limit,retry_delay,retry_backoff,singleton_key,
  singleton_on,dead_letter,policy,expire_in,keep_until
)
values(
  $1,$2,$3,$4,$5,$6,false,nullif($7,''),
  'epoch'::timestamp + interval '1 second' *
    ($8::integer * floor(date_part('epoch',now())/$8::integer)),
  $9,'exactly_once',interval '1 hour' * $10,now()+($11::integer*interval '1 day')
)
on conflict do nothing`, uuid.New(), name, data, icebergJobPriority, icebergJobRetryLimit,
		icebergJobRetryDelay, singletonKey, icebergJobSingletonSeconds, deadLetter, icebergJobExpireHours, retentionDays)
	return err
}

func ensureIcebergQueueTx(ctx context.Context, tx pgx.Tx, name, deadLetter string, retentionDays int) error {
	options, err := json.Marshal(map[string]any{
		"policy":           "exactly_once",
		"retryLimit":       icebergJobRetryLimit,
		"retryDelay":       icebergJobRetryDelay,
		"retryBackoff":     false,
		"expireInSeconds":  icebergJobExpireHours * 60 * 60,
		"retentionMinutes": retentionDays * 24 * 60,
		"deadLetter":       deadLetter,
	})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, "select pgboss_v10.create_queue($1,$2::json)", name, options)
	return err
}

func decodeDeleteIcebergResourcesJob(raw []byte, multiTenant bool) (deleteIcebergResourcesJob, error) {
	var payload deleteIcebergResourcesJob
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload, fmt.Errorf("decode %s job: %w", DeleteIcebergResourcesQueueName, err)
	}
	return validateDeleteIcebergResourcesJob(payload, multiTenant)
}

func validateDeleteIcebergResourcesJob(payload deleteIcebergResourcesJob, multiTenant bool) (deleteIcebergResourcesJob, error) {
	payload.CatalogID = strings.TrimSpace(payload.CatalogID)
	payload.Tenant.Ref = strings.TrimSpace(payload.Tenant.Ref)
	if _, err := uuid.Parse(payload.CatalogID); err != nil {
		return payload, fmt.Errorf("invalid %s job: catalogId must be a UUID", DeleteIcebergResourcesQueueName)
	}
	if multiTenant && payload.Tenant.Ref == "" {
		return payload, fmt.Errorf("invalid %s job: tenant.ref is required", DeleteIcebergResourcesQueueName)
	}
	return payload, nil
}

func decodeIcebergFleetJob(raw []byte, queueName string) (icebergFleetJob, error) {
	var payload icebergFleetJob
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload, fmt.Errorf("decode %s job: %w", queueName, err)
	}
	payload.Tenant.Ref = strings.TrimSpace(payload.Tenant.Ref)
	return payload, nil
}

func (q *Queue) runDeleteIcebergResources(ctx context.Context, job Job) error {
	payload, err := decodeDeleteIcebergResourcesJob(job.Data, q.cfg.MultiTenant)
	if err != nil {
		return err
	}
	tenantID := payload.Tenant.Ref
	if tenantID == "" {
		tenantID = q.cfg.TenantID
	}
	tenantDB, closeTenant, err := q.openIcebergTenantDatabase(ctx, tenantID)
	if err != nil {
		return err
	}
	defer closeTenant()

	coordinator, err := icebergcoord.NewCoordinator(q.db, tenantDB, q.icebergJobConfig(), tenantID)
	if err != nil {
		return fmt.Errorf("initialize %s worker: %w", DeleteIcebergResourcesQueueName, err)
	}
	return coordinator.DeleteCatalog(ctx, payload.CatalogID)
}

func (q *Queue) runReconcileIcebergCatalog(ctx context.Context, job Job) error {
	payload, err := decodeIcebergFleetJob(job.Data, ReconcileIcebergCatalogQueueName)
	if err != nil {
		return err
	}
	tenantID := payload.Tenant.Ref
	if tenantID == "" && !q.cfg.MultiTenant {
		tenantID = q.cfg.TenantID
	}
	coordinator, err := icebergcoord.NewCoordinator(q.db, nil, q.icebergJobConfig(), tenantID)
	if err != nil {
		return fmt.Errorf("initialize %s worker: %w", ReconcileIcebergCatalogQueueName, err)
	}
	return coordinator.Reconcile(ctx)
}

func (q *Queue) runSyncIcebergCatalogIDs(ctx context.Context, job Job) error {
	if _, err := decodeIcebergFleetJob(job.Data, SyncIcebergCatalogIDsQueueName); err != nil {
		return err
	}
	workerConfig := q.cfg
	coordinator, err := icebergcoord.NewCatalogIDCoordinator(q.db, nil, workerConfig, q.cfg.TenantID)
	if err != nil {
		return fmt.Errorf("initialize %s worker: %w", SyncIcebergCatalogIDsQueueName, err)
	}

	if !q.cfg.MultiTenant {
		return coordinator.SyncCatalogIDs(ctx, nil)
	}

	tenants, err := coordinator.CatalogTenants(ctx)
	if err != nil {
		return err
	}
	identities := make([]icebergcoord.CatalogIdentity, 0)
	for _, tenantID := range tenants {
		bootstrapOptions, optionsErr := controlplane.LoadTenantBootstrapOptions(ctx, q.db, q.cfg.EncryptionKey, tenantID)
		if optionsErr != nil {
			_ = q.setTenantMigrationState(ctx, tenantID, "FAILED")
			return fmt.Errorf("load tenant %s migration features before catalog ID sync: %w", tenantID, optionsErr)
		}
		bootstrapOptions.VectorEnabled = bootstrapOptions.VectorEnabled || q.cfg.VectorEnabled
		tenantDB, closeTenant, openErr := q.openIcebergTenantDatabase(ctx, tenantID)
		if openErr != nil {
			return openErr
		}
		// Match the native upgrade ordering: old tenant databases are migrated
		// before buckets_analytics is read for authoritative catalog UUIDs.
		if migrateErr := controlplane.BootstrapTenantDatabase(ctx, tenantDB, q.cfg, bootstrapOptions); migrateErr != nil {
			_ = q.setTenantMigrationState(ctx, tenantID, "FAILED")
			closeTenant()
			return fmt.Errorf("migrate tenant %s before catalog ID sync: %w", tenantID, migrateErr)
		}
		if stateErr := q.setTenantMigrationState(ctx, tenantID, "COMPLETED"); stateErr != nil {
			closeTenant()
			return fmt.Errorf("record tenant %s migration before catalog ID sync: %w", tenantID, stateErr)
		}
		tenantCoordinator, newErr := icebergcoord.NewCatalogIDCoordinator(q.db, tenantDB, workerConfig, tenantID)
		if newErr != nil {
			closeTenant()
			return fmt.Errorf("initialize catalog sync for tenant %s: %w", tenantID, newErr)
		}
		rows, loadErr := tenantCoordinator.TenantCatalogIdentities(ctx)
		closeTenant()
		if loadErr != nil {
			return fmt.Errorf("load analytics catalogs for tenant %s: %w", tenantID, loadErr)
		}
		identities = append(identities, rows...)
	}
	return coordinator.SyncCatalogIDs(ctx, identities)
}

// A durable job is itself proof that Iceberg was enabled for the originating
// tenant/request. Standalone multitenant workers commonly run with the global
// feature flag off, so only the job-scoped copy is enabled. NewCoordinator
// still validates the catalog URL, auth and shard configuration and therefore
// fails/retries safely when the worker cannot actually perform the operation.
func (q *Queue) icebergJobConfig() config.Config {
	cfg := q.cfg
	cfg.IcebergEnabled = true
	return cfg
}

func (q *Queue) openIcebergTenantDatabase(ctx context.Context, tenantID string) (*database.Pool, func(), error) {
	if !q.cfg.MultiTenant {
		return nil, func() {}, nil
	}
	if q.db == nil {
		return nil, func() {}, fmt.Errorf("Iceberg worker control database is not configured")
	}
	if tenantID == "" {
		return nil, func() {}, fmt.Errorf("Iceberg worker tenant is required")
	}

	databaseURL, err := controlplane.LoadDatabaseURL(ctx, q.db, q.cfg.EncryptionKey, tenantID)
	if err != nil {
		return nil, func() {}, fmt.Errorf("resolve Iceberg tenant %s: %w", tenantID, err)
	}
	tenantDB, err := database.Open(ctx, databaseURL)
	if err != nil {
		return nil, func() {}, fmt.Errorf("open Iceberg tenant %s database: %w", tenantID, err)
	}
	return tenantDB, tenantDB.Close, nil
}
