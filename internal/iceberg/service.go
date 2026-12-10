package iceberg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

var (
	ErrCatalog       = errors.New("catalog not found")
	ErrCatalogExists = errors.New("catalog already exists")
	ErrNamespace     = errors.New("namespace not found")
	ErrTable         = errors.New("table not found")
	ErrExists        = errors.New("table already exists")
	ErrNotEmpty      = errors.New("namespace is not empty")
	ErrConflict      = errors.New("commit conflict")
	ErrInvalid       = errors.New("invalid iceberg request")
)

var (
	bucketNamePattern   = regexp.MustCompile(`^[A-Za-z0-9_!.*'() &@$=;:+,?\-]+$`)
	resourceNamePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9_]*[a-z0-9])?$`)
)

// Service implements Storage's tenant-aware facade over an external Iceberg
// REST catalog. In multitenant mode db is the control-plane database and
// tenantDB owns storage.buckets_analytics; in single-tenant mode they are the
// same database.
type Service struct {
	db            *database.Pool
	tenantDB      *database.Pool
	cfg           config.Config
	remote        *RemoteClient
	coordinator   *Coordinator
	deletionQueue DeletionQueue
	tenantID      string
	multiTenant   bool
	initErr       error
	// mutationTx is the transaction boundary for externally visible mutations.
	// Keeping it injectable lets fault tests reproduce a successful PostgreSQL
	// COMMIT whose acknowledgement is lost, without weakening production paths.
	mutationTx func(context.Context, func(pgx.Tx) error) error
}

// New constructs the single-tenant service. The production entrypoint calls
// Ready before opening listeners, so invalid Catalog configuration cannot
// silently degrade into a local-only implementation.
func New(db *database.Pool, configs ...config.Config) *Service {
	cfg := config.Config{}
	if len(configs) > 0 {
		cfg = configs[0]
	}
	return newService(db, db, cfg, false)
}

// NewTenant constructs a multitenant service from the shared control database
// and the selected tenant database.
func NewTenant(controlDB, tenantDB *database.Pool, cfg config.Config) *Service {
	return newService(controlDB, tenantDB, cfg, true)
}

func newService(controlDB, tenantDB *database.Pool, cfg config.Config, multiTenant bool) *Service {
	tenantID := strings.TrimSpace(cfg.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}
	s := &Service{db: controlDB, tenantDB: tenantDB, cfg: cfg, tenantID: tenantID, multiTenant: multiTenant}
	if controlDB != nil {
		s.mutationTx = controlDB.Super
	}
	if !cfg.IcebergEnabled {
		s.initErr = errors.New("ICEBERG_ENABLED=true is required")
		return s
	}
	remote, err := newRemote(cfg)
	if err != nil {
		s.initErr = err
		return s
	}
	if remote == nil {
		s.initErr = errors.New("ICEBERG_CATALOG_URL is required when Iceberg is enabled")
		return s
	}
	s.remote = remote
	s.coordinator, s.initErr = NewCoordinator(controlDB, tenantDB, cfg, tenantID)
	return s
}

func (s *Service) Ready() error {
	if s == nil {
		return errors.New("Iceberg service is not configured")
	}
	if s.initErr != nil {
		return s.initErr
	}
	if s.db == nil || s.remote == nil || s.coordinator == nil {
		return errors.New("Iceberg service is not initialized")
	}
	if s.multiTenant && s.tenantDB == nil {
		return errors.New("Iceberg tenant database is not configured")
	}
	return nil
}

func (s *Service) SetDeletionQueue(queue DeletionQueue) { s.deletionQueue = queue }

func (s *Service) runMutationTx(ctx context.Context, fn func(pgx.Tx) error) error {
	if s.mutationTx != nil {
		return s.mutationTx(ctx, fn)
	}
	return s.db.Super(ctx, fn)
}

type Catalog struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	CreatedAt  time.Time `json:"created_at,omitempty"`
	UpdatedAt  time.Time `json:"updated_at,omitempty"`
	InternalID string    `json:"-"`
}

type Namespace struct {
	Name       string
	Properties map[string]any
	RemoteName string
}

type Table struct {
	Metadata        map[string]any
	Location        string
	ShardKey        string
	RemoteNamespace string
}

type catalogRecord struct {
	ID, Name             string
	CreatedAt, UpdatedAt time.Time
}

type namespaceRecord struct {
	ID, CatalogID, BucketName, Name, RemoteName string
	Metadata                                    map[string]any
}

type tableRecord struct {
	CatalogID, NamespaceID, BucketName, Name string
	DataLocation, MetadataLocation           string
	RemoteTableID, ShardKey, RemoteNamespace string
	Metadata                                 map[string]any
	ShardID                                  int64
}

func (s *Service) CreateCatalog(ctx context.Context, name string) (Catalog, error) {
	if err := s.Ready(); err != nil {
		return Catalog{}, err
	}
	if !validBucketName(name) {
		return Catalog{}, ErrInvalid
	}
	id := uuid.NewString()
	var record catalogRecord
	if s.multiTenant {
		// A previous process may have committed the tenant analytics bucket but
		// crashed before registering the control-plane catalog. An already
		// complete control record is a normal duplicate; an orphan tenant record
		// is repaired idempotently below.
		if existing, err := s.findCatalog(ctx, name, false); err == nil {
			// The control row is authoritative for the catalog UUID. Repair a
			// control-only row before reporting the normal duplicate response; this
			// is the retry path for a previous cross-database ambiguous commit.
			if _, _, repairErr := s.reconcileCatalogFacts(ctx, name, existing.ID, ""); repairErr != nil {
				return Catalog{}, repairErr
			}
			return Catalog{}, ErrCatalogExists
		} else if !errors.Is(err, ErrCatalog) {
			return Catalog{}, err
		}
		tenantInserted := false
		if err := s.tenantDB.Super(ctx, func(tx pgx.Tx) error {
			err := tx.QueryRow(ctx, `insert into storage.buckets_analytics(id,name) values($1,$2)
on conflict(name) where deleted_at is null do nothing
returning id::text,name,created_at,updated_at`, id, name).
				Scan(&record.ID, &record.Name, &record.CreatedAt, &record.UpdatedAt)
			if err == nil {
				tenantInserted = true
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			return tx.QueryRow(ctx, `select id::text,name,created_at,updated_at
from storage.buckets_analytics where name=$1 and deleted_at is null limit 1`, name).
				Scan(&record.ID, &record.Name, &record.CreatedAt, &record.UpdatedAt)
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) || isUniqueViolation(err) {
				return Catalog{}, ErrCatalogExists
			}
			return Catalog{}, err
		}
		err := s.runMutationTx(ctx, func(tx pgx.Tx) error {
			if err := lockResource(ctx, tx, "catalog", s.tenantID+":creation"); err != nil {
				return err
			}
			var existingID string
			err := tx.QueryRow(ctx, `select id::text from public.iceberg_catalogs
where tenant_id=$1 and name=$2 and deleted_at is null limit 1`, s.tenantID, record.Name).Scan(&existingID)
			if err == nil {
				if existingID == record.ID {
					return nil
				}
				return ErrCatalogExists
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if err := enforceLimit(ctx, tx, `select count(*) from public.iceberg_catalogs where tenant_id=$1 and deleted_at is null`, s.cfg.IcebergMaxCatalogs, "catalog", s.tenantID); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `insert into public.iceberg_catalogs(id,tenant_id,name,created_at,updated_at) values($1,$2,$3,$4,$5)`, record.ID, s.tenantID, record.Name, record.CreatedAt, record.UpdatedAt)
			return normalizeCatalogWrite(err)
		})
		if err != nil {
			// pgx cannot distinguish a rejected COMMIT from a COMMIT that reached
			// PostgreSQL and lost its acknowledgement. Re-read the control database
			// under the same creation lock. Only a positively observed absence may
			// compensate the tenant row, and the delete is restricted to the UUID
			// created by this request. If verification itself fails, preserve both
			// sides and let an ordinary retry converge them.
			verified, matches, verifyErr := s.reconcileCatalogFacts(ctx, name, record.ID, conditionalCatalogCleanupID(tenantInserted, record.ID))
			if verifyErr == nil && matches {
				return catalogResponse(verified), nil
			}
			if verifyErr != nil {
				return Catalog{}, errors.Join(err, fmt.Errorf("verify ambiguous Iceberg catalog write: %w", verifyErr))
			}
			return Catalog{}, err
		}
	} else {
		err := s.runMutationTx(ctx, func(tx pgx.Tx) error {
			if err := lockResource(ctx, tx, "catalog", s.tenantID+":creation"); err != nil {
				return err
			}
			if err := enforceLimit(ctx, tx, `select count(*) from storage.buckets_analytics where deleted_at is null`, s.cfg.IcebergMaxCatalogs, "catalog"); err != nil {
				return err
			}
			err := tx.QueryRow(ctx, `insert into storage.buckets_analytics(id,name) values($1,$2)
on conflict(name) where deleted_at is null do nothing
returning id::text,name,created_at,updated_at`, id, name).
				Scan(&record.ID, &record.Name, &record.CreatedAt, &record.UpdatedAt)
			if errors.Is(err, pgx.ErrNoRows) || isUniqueViolation(err) {
				return ErrCatalogExists
			}
			return err
		})
		if err != nil {
			return Catalog{}, err
		}
	}
	return catalogResponse(record), nil
}

func conditionalCatalogCleanupID(inserted bool, id string) string {
	if inserted {
		return id
	}
	return ""
}

// reconcileCatalogFacts serializes with catalog creation while comparing both
// databases. expectedID is empty for the normal duplicate-repair path. cleanupID
// is non-empty only when the caller knows that its tenant transaction inserted
// that exact UUID. A missing control row is therefore the only state that can
// trigger a compensating delete.
func (s *Service) reconcileCatalogFacts(ctx context.Context, name, expectedID, cleanupID string) (catalogRecord, bool, error) {
	var existing catalogRecord
	var found bool
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := lockResource(ctx, tx, "catalog", s.tenantID+":creation"); err != nil {
			return err
		}
		var err error
		existing, err = s.findCatalogTx(ctx, tx, name, false)
		if err == nil {
			found = true
			if err := lockResource(ctx, tx, "catalog", existing.ID); err != nil {
				return err
			}
			return s.ensureTenantCatalogRecord(ctx, existing)
		}
		if !errors.Is(err, ErrCatalog) {
			return err
		}
		if cleanupID == "" {
			return nil
		}
		return s.tenantDB.Super(ctx, func(tenantTx pgx.Tx) error {
			_, cleanupErr := tenantTx.Exec(ctx, `delete from storage.buckets_analytics where id=$1 and name=$2`, cleanupID, name)
			return cleanupErr
		})
	})
	if err != nil {
		return catalogRecord{}, false, err
	}
	if !found {
		return catalogRecord{}, false, nil
	}
	if expectedID != "" && existing.ID != expectedID {
		return existing, false, nil
	}
	return existing, true, nil
}

// ensureTenantCatalogRecord repairs the control-committed/tenant-missing half
// state. The active name is checked after the insert/update so UUID divergence
// is surfaced rather than silently attaching a control catalog to another
// tenant-side bucket.
func (s *Service) ensureTenantCatalogRecord(ctx context.Context, record catalogRecord) error {
	return s.tenantDB.Super(ctx, func(tx pgx.Tx) error {
		var existingID string
		err := tx.QueryRow(ctx, `select id::text from storage.buckets_analytics where name=$1 and deleted_at is null limit 1 for update`, record.Name).Scan(&existingID)
		if err == nil {
			if existingID != record.ID {
				return fmt.Errorf("Iceberg catalog %q has inconsistent control and tenant UUIDs", record.Name)
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		// A failed delete compensation can leave the matching row tombstoned.
		// Restore it first; otherwise create the exact control-plane UUID.
		tag, err := tx.Exec(ctx, `update storage.buckets_analytics set deleted_at=null,updated_at=now() where id=$1 and name=$2 and deleted_at is not null`, record.ID, record.Name)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			if _, err := tx.Exec(ctx, `insert into storage.buckets_analytics(id,name,created_at,updated_at) values($1,$2,$3,$4) on conflict do nothing`, record.ID, record.Name, record.CreatedAt, record.UpdatedAt); err != nil {
				return err
			}
		}
		if err := tx.QueryRow(ctx, `select id::text from storage.buckets_analytics where name=$1 and deleted_at is null limit 1`, record.Name).Scan(&existingID); err != nil {
			return err
		}
		if existingID != record.ID {
			return fmt.Errorf("Iceberg catalog %q has inconsistent control and tenant UUIDs", record.Name)
		}
		return nil
	})
}

func (s *Service) ListCatalogs(ctx context.Context, search string) ([]Catalog, error) {
	if err := s.Ready(); err != nil {
		return nil, err
	}
	result := []Catalog{}
	pattern := "%" + escapeLike(search) + "%"
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var rows pgx.Rows
		var err error
		if s.multiTenant {
			rows, err = tx.Query(ctx, `select id::text,name,created_at,updated_at from public.iceberg_catalogs where tenant_id=$1 and deleted_at is null and name like $2 escape '\' order by name`, s.tenantID, pattern)
		} else {
			rows, err = tx.Query(ctx, `select id::text,name,created_at,updated_at from storage.buckets_analytics where deleted_at is null and name like $1 escape '\' order by name`, pattern)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var record catalogRecord
			if err := rows.Scan(&record.ID, &record.Name, &record.CreatedAt, &record.UpdatedAt); err != nil {
				return err
			}
			result = append(result, catalogResponse(record))
		}
		return rows.Err()
	})
	return result, err
}

func (s *Service) DeleteCatalog(ctx context.Context, name string) error {
	if err := s.Ready(); err != nil {
		return err
	}
	if !validBucketName(name) {
		return ErrInvalid
	}
	// Native marks delete-iceberg-resources allowSync=false. Requiring the
	// durable queue prevents a remote outage or process crash from committing a
	// tombstone that no worker can ever finish.
	if !s.cfg.PGQueueEnabled || s.deletionQueue == nil {
		return errors.New("Iceberg catalog deletion requires PG_QUEUE_ENABLE=true and a storage worker")
	}
	record, err := s.findCatalog(ctx, name, false)
	if err != nil {
		return err
	}
	// The control database is the durable source of truth for this cross-DB
	// operation. Same-DB queues commit the tombstone and outbox together;
	// dedicated queues receive the cleanup intent immediately after commit and
	// the worker's tombstone recovery pass repairs an interrupted enqueue.
	queued := false
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := lockResource(ctx, tx, "catalog", record.ID); err != nil {
			return err
		}
		var tag pgconn.CommandTag
		var err error
		if s.multiTenant {
			tag, err = tx.Exec(ctx, `update public.iceberg_catalogs set deleted_at=now(),updated_at=now() where id=$1 and tenant_id=$2 and deleted_at is null`, record.ID, s.tenantID)
		} else {
			tag, err = tx.Exec(ctx, `update storage.buckets_analytics set deleted_at=now(),updated_at=now() where id=$1 and deleted_at is null`, record.ID)
		}
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrCatalog
		}
		var queueErr error
		queued, queueErr = s.deletionQueue.EnqueueDeleteIcebergResourcesTx(ctx, tx, s.tenantID, record.ID)
		return queueErr
	})
	if err != nil {
		return err
	}
	if !queued {
		if err := s.deletionQueue.EnqueueDeleteIcebergResources(ctx, s.tenantID, record.ID); err != nil {
			return fmt.Errorf("Iceberg catalog was tombstoned but cleanup enqueue failed: %w", err)
		}
	}
	if s.multiTenant {
		// This projection is intentionally best effort. The durable worker also
		// hard-deletes it, so a failed update or a crash here is healed from the
		// already committed control tombstone and queue job. Returning an error
		// would be misleading because the deletion intent cannot be rolled back.
		_ = s.tenantDB.Super(ctx, func(tx pgx.Tx) error {
			_, tenantErr := tx.Exec(ctx, `update storage.buckets_analytics set deleted_at=now(),updated_at=now() where id=$1 and deleted_at is null`, record.ID)
			return tenantErr
		})
	}
	return nil
}

func (s *Service) CreateNamespace(ctx context.Context, catalog, name string, properties map[string]any) (Namespace, error) {
	if err := s.Ready(); err != nil {
		return Namespace{}, err
	}
	if err := validateResourceName(name); err != nil {
		return Namespace{}, err
	}
	if properties == nil {
		properties = map[string]any{}
	}
	for _, value := range properties {
		if _, ok := value.(string); !ok {
			return Namespace{}, ErrInvalid
		}
	}
	encoded, err := json.Marshal(properties)
	if err != nil {
		return Namespace{}, ErrInvalid
	}
	var record namespaceRecord
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":creation"); err != nil {
			return err
		}
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		var raw []byte
		if s.multiTenant {
			if err := enforceLimit(ctx, tx, `select count(*) from public.iceberg_namespaces where tenant_id=$1`, s.cfg.IcebergMaxNamespaces, "namespace", s.tenantID); err != nil {
				return err
			}
			err = tx.QueryRow(ctx, `insert into public.iceberg_namespaces(tenant_id,catalog_id,bucket_name,name,metadata)
values($1,$2,$3,$4,$5)
on conflict(tenant_id,catalog_id,name) do update set metadata=public.iceberg_namespaces.metadata||excluded.metadata,updated_at=now()
returning id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'')`, s.tenantID, catalogRecord.ID, catalogRecord.Name, name, encoded).
				Scan(&record.ID, &record.CatalogID, &record.BucketName, &record.Name, &raw, &record.RemoteName)
		} else {
			if err := enforceLimit(ctx, tx, `select count(*) from storage.iceberg_namespaces`, s.cfg.IcebergMaxNamespaces, "namespace"); err != nil {
				return err
			}
			err = tx.QueryRow(ctx, `insert into storage.iceberg_namespaces(catalog_id,bucket_name,name,metadata)
values($1,$2,$3,$4)
on conflict(catalog_id,name) do update set metadata=storage.iceberg_namespaces.metadata||excluded.metadata,updated_at=now()
returning id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'')`, catalogRecord.ID, catalogRecord.Name, name, encoded).
				Scan(&record.ID, &record.CatalogID, &record.BucketName, &record.Name, &raw, &record.RemoteName)
		}
		if err == nil {
			record.Metadata, err = decodeJSONObject(raw)
		}
		return err
	})
	if err != nil {
		return Namespace{}, err
	}
	return namespaceResponse(s.tenantID, record), nil
}

func (s *Service) GetNamespace(ctx context.Context, catalog, name string) (Namespace, error) {
	if err := s.Ready(); err != nil {
		return Namespace{}, err
	}
	var record namespaceRecord
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		record, err = s.findNamespaceTx(ctx, tx, catalogRecord.ID, name)
		return err
	})
	if err != nil {
		return Namespace{}, err
	}
	return namespaceResponse(s.tenantID, record), nil
}

func (s *Service) ListNamespaces(ctx context.Context, catalog string) ([]Namespace, error) {
	if err := s.Ready(); err != nil {
		return nil, err
	}
	result := []Namespace{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		var rows pgx.Rows
		if s.multiTenant {
			rows, err = tx.Query(ctx, `select id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'') from public.iceberg_namespaces where tenant_id=$1 and catalog_id=$2 order by name`, s.tenantID, catalogRecord.ID)
		} else {
			rows, err = tx.Query(ctx, `select id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'') from storage.iceberg_namespaces where catalog_id=$1 order by name`, catalogRecord.ID)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var record namespaceRecord
			var raw []byte
			if err := rows.Scan(&record.ID, &record.CatalogID, &record.BucketName, &record.Name, &raw, &record.RemoteName); err != nil {
				return err
			}
			record.Metadata, err = decodeJSONObject(raw)
			if err != nil {
				return err
			}
			result = append(result, namespaceResponse(s.tenantID, record))
		}
		return rows.Err()
	})
	return result, err
}

func (s *Service) DropNamespace(ctx context.Context, catalog, name string) error {
	if err := s.Ready(); err != nil {
		return err
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		namespace, err := s.findNamespaceTx(ctx, tx, catalogRecord.ID, name)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+namespace.ID); err != nil {
			return err
		}
		var count int
		if s.multiTenant {
			err = tx.QueryRow(ctx, `select count(*) from public.iceberg_tables where tenant_id=$1 and namespace_id=$2`, s.tenantID, namespace.ID).Scan(&count)
		} else {
			err = tx.QueryRow(ctx, `select count(*) from storage.iceberg_tables where namespace_id=$1`, namespace.ID).Scan(&count)
		}
		if err != nil {
			return err
		}
		if count > 0 {
			return ErrNotEmpty
		}
		// A table creation reserves its resource before calling the remote
		// catalog. It is not visible in iceberg_tables yet, but deleting the
		// namespace would make a successfully-created remote table impossible to
		// attribute during reconciliation. Keep even an expired pending intent
		// until a create retry or the reconciler resolves it.
		resourcePrefix := icebergResourceKind + "::" + catalogRecord.ID + "::" + namespace.ID + "/%"
		var pendingCreate bool
		if err := tx.QueryRow(ctx, `
select exists(
  select 1 from public.shard_reservation
  where kind=$1 and tenant_id=$2 and resource_id like $3 and status='pending'
)`, icebergResourceKind, s.tenantID, resourcePrefix).Scan(&pendingCreate); err != nil {
			return err
		}
		if pendingCreate {
			return ErrNotEmpty
		}
		var tag pgconn.CommandTag
		if s.multiTenant {
			tag, err = tx.Exec(ctx, `delete from public.iceberg_namespaces where tenant_id=$1 and id=$2 and catalog_id=$3`, s.tenantID, namespace.ID, catalogRecord.ID)
		} else {
			tag, err = tx.Exec(ctx, `delete from storage.iceberg_namespaces where id=$1 and catalog_id=$2`, namespace.ID, catalogRecord.ID)
		}
		if err != nil {
			if isForeignKeyViolation(err) {
				return ErrNotEmpty
			}
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNamespace
		}
		return nil
	})
}

func (s *Service) CreateTable(ctx context.Context, catalog, namespace, name string, request map[string]any) (Table, error) {
	if err := s.Ready(); err != nil {
		return Table{}, err
	}
	if err := validateResourceName(name); err != nil {
		return Table{}, err
	}
	if request == nil {
		return Table{}, ErrInvalid
	}
	body := cloneMap(request)
	body["name"] = name
	var catalogRecord catalogRecord
	var namespaceRecord namespaceRecord
	var reservation Reservation
	var resource TableResource
	// Phase 1 commits the capacity reservation before any remote HTTP call.
	// The reservation lease is the durable operation claim while no database
	// transaction or connection is held across catalog latency.
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		catalogRecord, err = s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		namespaceRecord, err = s.findNamespaceTx(ctx, tx, catalogRecord.ID, namespace)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+namespaceRecord.ID); err != nil {
			return err
		}
		exists, err := s.tableExistsTx(ctx, tx, namespaceRecord.ID, name)
		if err != nil {
			return err
		}
		if exists {
			return ErrExists
		}
		if s.multiTenant {
			if err := enforceLimit(ctx, tx, `select count(*) from public.iceberg_tables where tenant_id=$1 and namespace_id=$2`, s.cfg.IcebergMaxTables, "table", s.tenantID, namespaceRecord.ID); err != nil {
				return err
			}
		} else if err := enforceLimit(ctx, tx, `select count(*) from storage.iceberg_tables where namespace_id=$1`, s.cfg.IcebergMaxTables, "table", namespaceRecord.ID); err != nil {
			return err
		}

		resource = TableResource{CatalogID: catalogRecord.ID, NamespaceID: namespaceRecord.ID, TableName: name}
		reservation, err = s.coordinator.ReserveTableTx(ctx, tx, resource)
		if err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return Table{}, err
	}

	shardKey := reservation.ShardKey
	remoteNamespace := namespaceResponse(s.tenantID, namespaceRecord).RemoteName
	if err := s.remote.createNamespace(ctx, shardKey, remoteNamespace); err != nil && remoteStatus(err) != 409 {
		_ = s.coordinator.CancelReservation(ctx, reservation.ID)
		return Table{}, err
	}
	remoteResult, createErr := s.remote.createTable(ctx, shardKey, remoteNamespace, body)
	remoteObserved := false
	if createErr != nil {
		mayHaveSucceeded := remoteMutationMayHaveSucceeded(createErr)
		var loadErr error
		if mayHaveSucceeded {
			var loaded map[string]any
			loaded, loadErr = s.remote.loadTable(ctx, shardKey, remoteNamespace, name)
			if loadErr == nil {
				remoteResult = loaded
				createErr = nil
			}
		}
		if createErr != nil {
			if !mayHaveSucceeded || isRemoteNotFound(loadErr) || remoteStatus(createErr) == 409 {
				_ = s.coordinator.CancelReservation(ctx, reservation.ID)
			}
			if remoteStatus(createErr) == 409 {
				return Table{}, ErrExists
			}
			return Table{}, createErr
		}
	}
	remoteObserved = true
	result, err := parseRemoteTable(remoteResult, request)
	if err != nil {
		return Table{}, err
	}
	result.ShardKey = shardKey
	result.RemoteNamespace = remoteNamespace
	metadataBytes, dataLocation, remoteID, err := encodeTableProjection(result)
	if err != nil {
		return Table{}, err
	}

	// Phase 2 revalidates identity/limits and atomically publishes the local
	// projection with reservation confirmation. It contains no remote I/O.
	err = s.runMutationTx(ctx, func(tx pgx.Tx) error {
		currentCatalog, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		currentNamespace, err := s.findNamespaceTx(ctx, tx, currentCatalog.ID, namespace)
		if err != nil {
			return err
		}
		if currentCatalog.ID != catalogRecord.ID || currentNamespace.ID != namespaceRecord.ID {
			return errors.New("Iceberg catalog or namespace changed during table creation")
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+namespaceRecord.ID); err != nil {
			return err
		}
		if existing, findErr := s.findTableTx(ctx, tx, catalog, namespace, name); findErr == nil {
			if tableRecordMatchesResult(existing, result, shardKey, remoteNamespace) {
				return s.coordinator.ConfirmReservationTx(ctx, tx, reservation.ID, resource)
			}
			return ErrExists
		} else if !errors.Is(findErr, ErrTable) {
			return findErr
		}
		if s.multiTenant {
			if err := enforceLimit(ctx, tx, `select count(*) from public.iceberg_tables where tenant_id=$1 and namespace_id=$2`, s.cfg.IcebergMaxTables, "table", s.tenantID, namespaceRecord.ID); err != nil {
				return err
			}
		} else if err := enforceLimit(ctx, tx, `select count(*) from storage.iceberg_tables where namespace_id=$1`, s.cfg.IcebergMaxTables, "table", namespaceRecord.ID); err != nil {
			return err
		}
		if s.multiTenant {
			_, err = tx.Exec(ctx, `insert into public.iceberg_tables(tenant_id,catalog_id,bucket_name,namespace_id,name,location,remote_table_id,shard_key,shard_id,metadata_cache,metadata_location)
values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, s.tenantID, catalogRecord.ID, catalogRecord.Name, namespaceRecord.ID, name, dataLocation, remoteID, reservation.ShardKey, reservation.ShardID, metadataBytes, result.Location)
		} else {
			_, err = tx.Exec(ctx, `insert into storage.iceberg_tables(catalog_id,bucket_name,namespace_id,name,location,remote_table_id,shard_key,shard_id,coordination_shard_id,metadata_cache,metadata_location)
values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, catalogRecord.ID, catalogRecord.Name, namespaceRecord.ID, name, dataLocation, remoteID, reservation.ShardKey, reservation.ShardKey, reservation.ShardID, metadataBytes, result.Location)
		}
		if err != nil {
			if isUniqueViolation(err) {
				return ErrExists
			}
			return err
		}
		return s.coordinator.ConfirmReservationTx(ctx, tx, reservation.ID, resource)
	})
	if err != nil {
		// Never compensate solely from a transaction/transport error: COMMIT may
		// already have succeeded. First accept an exactly matching committed row;
		// if it is absent, make one local-only finalization attempt against the
		// observed remote table. A process crash before this point is handled by
		// the durable periodic reconciler.
		if remoteObserved {
			if repaired, repairErr := s.repairCreatedTableAfterError(ctx, catalog, namespace, name, result, shardKey, remoteNamespace); repairErr == nil && repaired {
				return result, nil
			}
		}
		return Table{}, err
	}
	return result, nil
}

func remoteMutationMayHaveSucceeded(err error) bool {
	status := remoteStatus(err)
	return status == 0 || status == 409 || status >= 500
}

func (s *Service) repairCreatedTableAfterError(ctx context.Context, catalog, namespace, name string, result Table, shardKey, remoteNamespace string) (bool, error) {
	if result.Metadata == nil || shardKey == "" || remoteNamespace == "" {
		return false, nil
	}
	if existing, err := s.findTable(ctx, catalog, namespace, name); err == nil {
		return tableRecordMatchesResult(existing, result, shardKey, remoteNamespace), nil
	} else if !errors.Is(err, ErrTable) {
		return false, err
	}

	repaired := false
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		namespaceRecord, err := s.findNamespaceTx(ctx, tx, catalogRecord.ID, namespace)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+namespaceRecord.ID); err != nil {
			return err
		}
		if existing, err := s.findTableTx(ctx, tx, catalog, namespace, name); err == nil {
			repaired = tableRecordMatchesResult(existing, result, shardKey, remoteNamespace)
			if !repaired {
				return errors.New("local Iceberg table conflicts with the observed remote table")
			}
			return nil
		} else if !errors.Is(err, ErrTable) {
			return err
		}
		if s.multiTenant {
			if err := enforceLimit(ctx, tx, `select count(*) from public.iceberg_tables where tenant_id=$1 and namespace_id=$2`, s.cfg.IcebergMaxTables, "table", s.tenantID, namespaceRecord.ID); err != nil {
				return err
			}
		} else if err := enforceLimit(ctx, tx, `select count(*) from storage.iceberg_tables where namespace_id=$1`, s.cfg.IcebergMaxTables, "table", namespaceRecord.ID); err != nil {
			return err
		}
		resource := TableResource{CatalogID: catalogRecord.ID, NamespaceID: namespaceRecord.ID, TableName: name}
		reservation, err := s.coordinator.ReserveTableTx(ctx, tx, resource)
		if err != nil {
			return err
		}
		if reservation.ShardKey != shardKey {
			return fmt.Errorf("observed Iceberg table is on shard %q but reservation selected %q; reconciliation required", shardKey, reservation.ShardKey)
		}
		metadataBytes, dataLocation, remoteID, err := encodeTableProjection(result)
		if err != nil {
			return err
		}
		if s.multiTenant {
			_, err = tx.Exec(ctx, `insert into public.iceberg_tables(tenant_id,catalog_id,bucket_name,namespace_id,name,location,remote_table_id,shard_key,shard_id,metadata_cache,metadata_location)
values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, s.tenantID, catalogRecord.ID, catalogRecord.Name, namespaceRecord.ID, name, dataLocation, remoteID, shardKey, reservation.ShardID, metadataBytes, result.Location)
		} else {
			_, err = tx.Exec(ctx, `insert into storage.iceberg_tables(catalog_id,bucket_name,namespace_id,name,location,remote_table_id,shard_key,shard_id,coordination_shard_id,metadata_cache,metadata_location)
values($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, catalogRecord.ID, catalogRecord.Name, namespaceRecord.ID, name, dataLocation, remoteID, shardKey, shardKey, reservation.ShardID, metadataBytes, result.Location)
		}
		if err != nil {
			return err
		}
		if err := s.coordinator.ConfirmReservationTx(ctx, tx, reservation.ID, resource); err != nil {
			return err
		}
		repaired = true
		return nil
	})
	if err != nil {
		// The repair COMMIT has the same acknowledgement ambiguity. One final
		// read accepts only the exact projection we attempted to persist.
		if existing, factErr := s.findTable(ctx, catalog, namespace, name); factErr == nil && tableRecordMatchesResult(existing, result, shardKey, remoteNamespace) {
			return true, nil
		}
		return false, err
	}
	return repaired, nil
}

func encodeTableProjection(result Table) ([]byte, string, string, error) {
	metadataBytes, err := json.Marshal(result.Metadata)
	if err != nil {
		return nil, "", "", err
	}
	dataLocation, _ := result.Metadata["location"].(string)
	if strings.TrimSpace(dataLocation) == "" {
		return nil, "", "", errors.New("remote Iceberg catalog returned table metadata without location")
	}
	remoteID, _ := result.Metadata["table-uuid"].(string)
	if strings.TrimSpace(remoteID) == "" {
		return nil, "", "", errors.New("remote Iceberg catalog returned table metadata without table UUID")
	}
	return metadataBytes, dataLocation, remoteID, nil
}

func tableRecordMatchesResult(record tableRecord, result Table, shardKey, remoteNamespace string) bool {
	if record.ShardKey != shardKey || record.RemoteNamespace != remoteNamespace {
		return false
	}
	_, dataLocation, remoteID, err := encodeTableProjection(result)
	if err != nil || record.DataLocation != dataLocation || record.MetadataLocation != result.Location {
		return false
	}
	if remoteID != "" && record.RemoteTableID != "" && remoteID != record.RemoteTableID {
		return false
	}
	return jsonFingerprint(record.Metadata) == jsonFingerprint(result.Metadata)
}

func (s *Service) GetTable(ctx context.Context, catalog, namespace, name string) (Table, error) {
	if err := s.Ready(); err != nil {
		return Table{}, err
	}
	record, err := s.findTable(ctx, catalog, namespace, name)
	if err != nil {
		return Table{}, err
	}
	remoteResult, err := s.remote.loadTable(ctx, record.ShardKey, record.RemoteNamespace, name)
	if remoteStatus(err) == 404 {
		return Table{}, ErrTable
	}
	if err != nil {
		return Table{}, err
	}
	result, err := parseRemoteTable(remoteResult, record.Metadata)
	if err != nil {
		return Table{}, err
	}
	if result.Location == "" {
		result.Location = record.MetadataLocation
	}
	result.ShardKey = record.ShardKey
	result.RemoteNamespace = record.RemoteNamespace
	return result, nil
}

func (s *Service) ListTables(ctx context.Context, catalog, namespace string, limit int) ([]string, error) {
	if err := s.Ready(); err != nil {
		return nil, err
	}
	result := []string{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
		if err != nil {
			return err
		}
		namespaceRecord, err := s.findNamespaceTx(ctx, tx, catalogRecord.ID, namespace)
		if err != nil {
			return err
		}
		var rows pgx.Rows
		if s.multiTenant {
			if limit > 0 {
				rows, err = tx.Query(ctx, `select name from public.iceberg_tables where tenant_id=$1 and namespace_id=$2 order by name limit $3`, s.tenantID, namespaceRecord.ID, limit)
			} else {
				rows, err = tx.Query(ctx, `select name from public.iceberg_tables where tenant_id=$1 and namespace_id=$2 order by name`, s.tenantID, namespaceRecord.ID)
			}
		} else if limit > 0 {
			rows, err = tx.Query(ctx, `select name from storage.iceberg_tables where namespace_id=$1 order by name limit $2`, namespaceRecord.ID, limit)
		} else {
			rows, err = tx.Query(ctx, `select name from storage.iceberg_tables where namespace_id=$1 order by name`, namespaceRecord.ID)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tableName string
			if err := rows.Scan(&tableName); err != nil {
				return err
			}
			result = append(result, tableName)
		}
		return rows.Err()
	})
	return result, err
}

func (s *Service) DeleteTable(ctx context.Context, catalog, namespace, name string, purge bool) error {
	if err := s.Ready(); err != nil {
		return err
	}
	record, err := s.findTable(ctx, catalog, namespace, name)
	if err != nil {
		return err
	}
	// Remote deletion is idempotent and intentionally occurs with no database
	// transaction open. A crash here leaves the local projection for retry or
	// periodic reconciliation; it never holds a pool slot for catalog latency.
	if err := s.remote.dropTable(ctx, record.ShardKey, record.RemoteNamespace, name, purge); err != nil && remoteStatus(err) != 404 {
		return err
	}
	err = s.runMutationTx(ctx, func(tx pgx.Tx) error {
		current, err := s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+current.NamespaceID); err != nil {
			return err
		}
		current, err = s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		// Do not let a stale delete remove a table recreated under the same
		// logical name, or a projection changed by a concurrent commit.
		if tableRecordFingerprint(current) != tableRecordFingerprint(record) {
			return ErrConflict
		}
		var tag pgconn.CommandTag
		if s.multiTenant {
			tag, err = tx.Exec(ctx, `delete from public.iceberg_tables where tenant_id=$1 and catalog_id=$2 and namespace_id=$3 and name=$4`, s.tenantID, current.CatalogID, current.NamespaceID, name)
		} else {
			tag, err = tx.Exec(ctx, `delete from storage.iceberg_tables where catalog_id=$1 and namespace_id=$2 and name=$3`, current.CatalogID, current.NamespaceID, name)
		}
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrTable
		}
		resource := TableResource{CatalogID: current.CatalogID, NamespaceID: current.NamespaceID, TableName: name}
		if err := s.coordinator.FreeTableTx(ctx, tx, current.ShardID, resource); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		if _, factErr := s.findTable(ctx, catalog, namespace, name); errors.Is(factErr, ErrTable) {
			err = nil
		} else {
			return err
		}
	}

	// Empty-namespace cleanup is also remote-only. Reconcile repeats it after
	// transient failures, so table deletion remains safely retryable.
	tables, listErr := s.remote.listTables(ctx, record.ShardKey, record.RemoteNamespace, 1)
	if remoteStatus(listErr) == 404 {
		return nil
	}
	if listErr != nil {
		return listErr
	}
	identifiers, parseErr := requiredRemoteArray(tables, "identifiers")
	if parseErr != nil {
		return parseErr
	}
	if len(identifiers) == 0 {
		if dropErr := s.remote.dropNamespace(ctx, record.ShardKey, record.RemoteNamespace); dropErr != nil && remoteStatus(dropErr) != 404 {
			return dropErr
		}
	}
	return nil
}

func (s *Service) Commit(ctx context.Context, catalog, namespace, name string, requirements []any, updates []any) (Table, error) {
	if err := s.Ready(); err != nil {
		return Table{}, err
	}
	base, err := s.findTable(ctx, catalog, namespace, name)
	if err != nil {
		return Table{}, err
	}
	remoteResult, commitErr := s.remote.commitTable(ctx, base.ShardKey, base.RemoteNamespace, name, map[string]any{"requirements": requirements, "updates": updates})
	if commitErr != nil && remoteMutationMayHaveSucceeded(commitErr) {
		loaded, loadErr := s.remote.loadTable(ctx, base.ShardKey, base.RemoteNamespace, name)
		if loadErr == nil && commitResultReflectsIntent(base, loaded, requirements, updates) {
			remoteResult = loaded
			commitErr = nil
		}
	}
	if remoteStatus(commitErr) == 409 {
		return Table{}, ErrConflict
	}
	if remoteStatus(commitErr) == 404 {
		return Table{}, ErrTable
	}
	if commitErr != nil {
		return Table{}, commitErr
	}
	result, err := parseRemoteTable(remoteResult, base.Metadata)
	if err != nil {
		return Table{}, err
	}
	if result.Location == "" {
		result.Location = base.MetadataLocation
	}
	result.ShardKey, result.RemoteNamespace = base.ShardKey, base.RemoteNamespace
	// Publish only if the local projection is still the one used to issue the
	// remote optimistic commit. This short transaction has no catalog call.
	err = s.runMutationTx(ctx, func(tx pgx.Tx) error {
		current, err := s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+current.NamespaceID); err != nil {
			return err
		}
		current, err = s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		if tableRecordMatchesResult(current, result, result.ShardKey, result.RemoteNamespace) {
			return nil
		}
		if tableRecordFingerprint(current) != tableRecordFingerprint(base) {
			return ErrConflict
		}
		return s.updateTableProjectionTx(ctx, tx, current, result)
	})
	if err != nil {
		// A failed UPDATE or COMMIT acknowledgement cannot tell us whether the
		// projection committed. Repair only while the local row still equals the
		// captured base fingerprint, and only if a fresh remote load still equals
		// the response we are trying to persist. This prevents an older response
		// from overwriting a later, unrelated commit.
		if repaired, repairErr := s.repairCommitProjection(ctx, catalog, namespace, name, base, result); repairErr == nil && repaired {
			return result, nil
		}
	}
	return result, err
}

func cloneTableRecord(record tableRecord) tableRecord {
	record.Metadata = cloneMap(record.Metadata)
	return record
}

func (s *Service) updateTableProjectionTx(ctx context.Context, tx pgx.Tx, record tableRecord, result Table) error {
	metadataBytes, err := json.Marshal(result.Metadata)
	if err != nil {
		return err
	}
	dataLocation, _ := result.Metadata["location"].(string)
	if dataLocation == "" {
		dataLocation = record.DataLocation
	}
	remoteID, _ := result.Metadata["table-uuid"].(string)
	if remoteID == "" {
		remoteID = record.RemoteTableID
	}
	if record.RemoteTableID != "" && remoteID != "" && record.RemoteTableID != remoteID {
		return errors.New("remote Iceberg table UUID changed during commit")
	}
	metadataLocation := result.Location
	if metadataLocation == "" {
		metadataLocation = record.MetadataLocation
	}
	var tag pgconn.CommandTag
	if s.multiTenant {
		tag, err = tx.Exec(ctx, `update public.iceberg_tables set location=$5,remote_table_id=$6,metadata_cache=$7,metadata_location=$8,updated_at=now() where tenant_id=$1 and catalog_id=$2 and namespace_id=$3 and name=$4`, s.tenantID, record.CatalogID, record.NamespaceID, record.Name, dataLocation, remoteID, metadataBytes, metadataLocation)
	} else {
		tag, err = tx.Exec(ctx, `update storage.iceberg_tables set location=$4,remote_table_id=$5,metadata_cache=$6,metadata_location=$7,updated_at=now() where catalog_id=$1 and namespace_id=$2 and name=$3`, record.CatalogID, record.NamespaceID, record.Name, dataLocation, remoteID, metadataBytes, metadataLocation)
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTable
	}
	return nil
}

func (s *Service) repairCommitProjection(ctx context.Context, catalog, namespace, name string, base tableRecord, expected Table) (bool, error) {
	current, err := s.findTable(ctx, catalog, namespace, name)
	if err != nil {
		return false, err
	}
	if tableRecordMatchesResult(current, expected, expected.ShardKey, expected.RemoteNamespace) {
		return true, nil
	}
	if tableRecordFingerprint(current) != tableRecordFingerprint(base) {
		return false, errors.New("local Iceberg table changed after the ambiguous commit")
	}
	// Verify the remote fact without holding a PostgreSQL connection or lock.
	loaded, err := s.remote.loadTable(ctx, base.ShardKey, base.RemoteNamespace, name)
	if err != nil {
		return false, fmt.Errorf("verify remote Iceberg commit: %w", err)
	}
	remoteCurrent, err := parseRemoteTable(loaded, nil)
	if err != nil {
		return false, err
	}
	if remoteCurrent.Location == "" {
		remoteCurrent.Location = base.MetadataLocation
	}
	remoteCurrent.ShardKey, remoteCurrent.RemoteNamespace = base.ShardKey, base.RemoteNamespace
	if !tableResultsEqual(remoteCurrent, expected) {
		return false, errors.New("remote Iceberg table changed after the ambiguous commit")
	}

	repaired := false
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		current, err := s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		if err := lockResource(ctx, tx, "namespace", s.tenantID+":"+current.NamespaceID); err != nil {
			return err
		}
		current, err = s.findTableTx(ctx, tx, catalog, namespace, name)
		if err != nil {
			return err
		}
		if tableRecordMatchesResult(current, expected, expected.ShardKey, expected.RemoteNamespace) {
			repaired = true
			return nil
		}
		if tableRecordFingerprint(current) != tableRecordFingerprint(base) {
			return errors.New("local Iceberg table changed after the ambiguous commit")
		}
		if err := s.updateTableProjectionTx(ctx, tx, current, remoteCurrent); err != nil {
			return err
		}
		repaired = true
		return nil
	})
	if err != nil {
		// The repair transaction can itself lose its COMMIT acknowledgement.
		if current, factErr := s.findTable(ctx, catalog, namespace, name); factErr == nil && tableRecordMatchesResult(current, expected, expected.ShardKey, expected.RemoteNamespace) {
			return true, nil
		}
		return false, err
	}
	return repaired, nil
}

func commitResultReflectsIntent(record tableRecord, remote map[string]any, requirements, updates []any) bool {
	metadata, ok := remote["metadata"].(map[string]any)
	if !ok || metadata == nil || len(updates) == 0 {
		return false
	}
	expectedUUID := record.RemoteTableID
	if expectedUUID == "" {
		expectedUUID, _ = record.Metadata["table-uuid"].(string)
	}
	actualUUID, _ := metadata["table-uuid"].(string)
	if expectedUUID == "" || actualUUID == "" || expectedUUID != actualUUID {
		return false
	}
	if !requirementsMatchMetadata(record.Metadata, requirements) || !metadataReflectsUpdates(metadata, updates) {
		return false
	}
	remoteMetadataLocation, _ := remote["metadata-location"].(string)
	return jsonFingerprint(record.Metadata) != jsonFingerprint(metadata) || record.MetadataLocation != remoteMetadataLocation
}

func requirementsMatchMetadata(metadata map[string]any, requirements []any) bool {
	for _, raw := range requirements {
		requirement, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		typeName, _ := requirement["type"].(string)
		switch typeName {
		case "assert-table-uuid":
			if !jsonValuesEqual(metadata["table-uuid"], requirement["uuid"]) {
				return false
			}
		case "assert-ref-snapshot-id":
			ref, _ := requirement["ref"].(string)
			actual, exists := snapshotRefID(metadata, ref)
			expected, expectsValue := requirement["snapshot-id"]
			if expected == nil {
				if exists {
					return false
				}
			} else if !expectsValue || !exists || !jsonValuesEqual(actual, expected) {
				return false
			}
		case "assert-last-assigned-field-id":
			if !jsonValuesEqual(metadata["last-column-id"], requirement["last-assigned-field-id"]) {
				return false
			}
		case "assert-current-schema-id":
			if !jsonValuesEqual(metadata["current-schema-id"], requirement["current-schema-id"]) {
				return false
			}
		case "assert-last-assigned-partition-id":
			if !jsonValuesEqual(metadata["last-partition-id"], requirement["last-assigned-partition-id"]) {
				return false
			}
		case "assert-default-spec-id":
			if !jsonValuesEqual(metadata["default-spec-id"], requirement["default-spec-id"]) {
				return false
			}
		case "assert-default-sort-order-id":
			if !jsonValuesEqual(metadata["default-sort-order-id"], requirement["default-sort-order-id"]) {
				return false
			}
		default:
			// assert-create cannot be true for Commit on an existing table, and an
			// unknown assertion is not safe evidence for accepting a 409.
			return false
		}
	}
	return true
}

func snapshotRefID(metadata map[string]any, ref string) (any, bool) {
	refs, _ := metadata["refs"].(map[string]any)
	if entry, ok := refs[ref].(map[string]any); ok {
		value, exists := entry["snapshot-id"]
		return value, exists
	}
	if ref == "main" {
		value, exists := metadata["current-snapshot-id"]
		return value, exists
	}
	return nil, false
}

func metadataReflectsUpdates(metadata map[string]any, updates []any) bool {
	var lastSchemaID, lastSpecID, lastSortOrderID any
	for _, raw := range updates {
		update, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		action, _ := update["action"].(string)
		switch action {
		case "assign-uuid":
			if !jsonValuesEqual(metadata["table-uuid"], update["uuid"]) {
				return false
			}
		case "upgrade-format-version":
			if !jsonValuesEqual(metadata["format-version"], update["format-version"]) {
				return false
			}
		case "add-schema":
			schema, ok := update["schema"].(map[string]any)
			if !ok || schema["schema-id"] == nil || !arrayContainsObject(metadata["schemas"], "schema-id", schema["schema-id"], schema) {
				return false
			}
			lastSchemaID = schema["schema-id"]
		case "set-current-schema":
			target := resolveLastAddedID(update["schema-id"], lastSchemaID)
			if target == nil || !jsonValuesEqual(metadata["current-schema-id"], target) {
				return false
			}
		case "add-spec":
			spec, ok := update["spec"].(map[string]any)
			if !ok || spec["spec-id"] == nil || !arrayContainsObject(metadata["partition-specs"], "spec-id", spec["spec-id"], spec) {
				return false
			}
			lastSpecID = spec["spec-id"]
		case "set-default-spec":
			target := resolveLastAddedID(update["spec-id"], lastSpecID)
			if target == nil || !jsonValuesEqual(metadata["default-spec-id"], target) {
				return false
			}
		case "add-sort-order":
			order, ok := update["sort-order"].(map[string]any)
			if !ok || order["order-id"] == nil || !arrayContainsObject(metadata["sort-orders"], "order-id", order["order-id"], order) {
				return false
			}
			lastSortOrderID = order["order-id"]
		case "set-default-sort-order":
			target := resolveLastAddedID(update["sort-order-id"], lastSortOrderID)
			if target == nil || !jsonValuesEqual(metadata["default-sort-order-id"], target) {
				return false
			}
		case "add-snapshot":
			snapshot, ok := update["snapshot"].(map[string]any)
			if !ok || snapshot["snapshot-id"] == nil || !arrayContainsObject(metadata["snapshots"], "snapshot-id", snapshot["snapshot-id"], snapshot) {
				return false
			}
		case "set-snapshot-ref":
			refName, _ := update["ref-name"].(string)
			refs, _ := metadata["refs"].(map[string]any)
			actual, ok := refs[refName].(map[string]any)
			if refName == "" || !ok || !mapContainsJSON(actual, omitKeys(update, "action", "ref-name")) {
				return false
			}
		case "remove-snapshots":
			if arrayContainsAnyID(metadata["snapshots"], "snapshot-id", update["snapshot-ids"]) {
				return false
			}
		case "remove-snapshot-ref":
			refName, _ := update["ref-name"].(string)
			refs, _ := metadata["refs"].(map[string]any)
			if _, exists := refs[refName]; refName == "" || exists {
				return false
			}
		case "set-location":
			if !jsonValuesEqual(metadata["location"], update["location"]) {
				return false
			}
		case "set-properties":
			properties, _ := metadata["properties"].(map[string]any)
			desired, ok := update["updates"].(map[string]any)
			if !ok || !mapContainsJSON(properties, desired) {
				return false
			}
		case "remove-properties":
			properties, _ := metadata["properties"].(map[string]any)
			if mapContainsAnyKey(properties, update["removals"]) {
				return false
			}
		case "set-statistics":
			statistics, ok := update["statistics"].(map[string]any)
			if !ok || statistics["snapshot-id"] == nil || !arrayContainsObject(metadata["statistics"], "snapshot-id", statistics["snapshot-id"], statistics) {
				return false
			}
		case "remove-statistics":
			if arrayContainsID(metadata["statistics"], "snapshot-id", update["snapshot-id"]) {
				return false
			}
		case "set-partition-statistics":
			statistics, ok := update["partition-statistics"].(map[string]any)
			if !ok || statistics["snapshot-id"] == nil || !arrayContainsObject(metadata["partition-statistics"], "snapshot-id", statistics["snapshot-id"], statistics) {
				return false
			}
		case "remove-partition-statistics":
			if arrayContainsID(metadata["partition-statistics"], "snapshot-id", update["snapshot-id"]) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func resolveLastAddedID(value, last any) any {
	if jsonValuesEqual(value, json.Number("-1")) {
		return last
	}
	return value
}

func arrayContainsObject(raw any, idKey string, id any, expected map[string]any) bool {
	entries, _ := raw.([]any)
	for _, entry := range entries {
		actual, ok := entry.(map[string]any)
		if ok && jsonValuesEqual(actual[idKey], id) && mapContainsJSON(actual, expected) {
			return true
		}
	}
	return false
}

func arrayContainsID(raw any, idKey string, id any) bool {
	entries, _ := raw.([]any)
	for _, entry := range entries {
		actual, ok := entry.(map[string]any)
		if ok && jsonValuesEqual(actual[idKey], id) {
			return true
		}
	}
	return false
}

func arrayContainsAnyID(raw any, idKey string, idsRaw any) bool {
	ids, ok := idsRaw.([]any)
	if !ok {
		return true
	}
	for _, id := range ids {
		if arrayContainsID(raw, idKey, id) {
			return true
		}
	}
	return false
}

func mapContainsAnyKey(values map[string]any, keysRaw any) bool {
	keys, ok := keysRaw.([]any)
	if !ok {
		return true
	}
	for _, raw := range keys {
		key, ok := raw.(string)
		if !ok {
			return true
		}
		if _, exists := values[key]; exists {
			return true
		}
	}
	return false
}

func omitKeys(value map[string]any, keys ...string) map[string]any {
	result := cloneMap(value)
	for _, key := range keys {
		delete(result, key)
	}
	return result
}

func mapContainsJSON(actual, expected map[string]any) bool {
	if expected == nil {
		return false
	}
	for key, expectedValue := range expected {
		actualValue, exists := actual[key]
		if !exists {
			return false
		}
		expectedMap, expectedIsMap := expectedValue.(map[string]any)
		actualMap, actualIsMap := actualValue.(map[string]any)
		if expectedIsMap {
			if !actualIsMap || !mapContainsJSON(actualMap, expectedMap) {
				return false
			}
			continue
		}
		if !jsonValuesEqual(actualValue, expectedValue) {
			return false
		}
	}
	return true
}

func jsonValuesEqual(left, right any) bool {
	return jsonFingerprint(left) == jsonFingerprint(right)
}

func jsonFingerprint(value any) [sha256.Size]byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		return sha256.Sum256([]byte("<invalid-json>"))
	}
	return sha256.Sum256(encoded)
}

func tableRecordFingerprint(record tableRecord) [sha256.Size]byte {
	return jsonFingerprint(map[string]any{
		"catalog-id":        record.CatalogID,
		"namespace-id":      record.NamespaceID,
		"name":              record.Name,
		"data-location":     record.DataLocation,
		"metadata-location": record.MetadataLocation,
		"remote-table-id":   record.RemoteTableID,
		"shard-key":         record.ShardKey,
		"remote-namespace":  record.RemoteNamespace,
		"metadata":          record.Metadata,
	})
}

func tableResultsEqual(left, right Table) bool {
	return left.Location == right.Location && left.ShardKey == right.ShardKey && left.RemoteNamespace == right.RemoteNamespace && jsonFingerprint(left.Metadata) == jsonFingerprint(right.Metadata)
}

func (s *Service) findCatalog(ctx context.Context, name string, deleted bool) (catalogRecord, error) {
	var result catalogRecord
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		result, err = s.findCatalogTx(ctx, tx, name, deleted)
		return err
	})
	return result, err
}

func (s *Service) findCatalogTx(ctx context.Context, tx pgx.Tx, name string, deleted bool) (catalogRecord, error) {
	var result catalogRecord
	deletedClause := " and deleted_at is null"
	if deleted {
		deletedClause = ""
	}
	var err error
	if s.multiTenant {
		err = tx.QueryRow(ctx, `select id::text,name,created_at,updated_at from public.iceberg_catalogs where tenant_id=$1 and name=$2`+deletedClause+` limit 1`, s.tenantID, name).
			Scan(&result.ID, &result.Name, &result.CreatedAt, &result.UpdatedAt)
	} else {
		err = tx.QueryRow(ctx, `select id::text,name,created_at,updated_at from storage.buckets_analytics where name=$1`+deletedClause+` limit 1`, name).
			Scan(&result.ID, &result.Name, &result.CreatedAt, &result.UpdatedAt)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return catalogRecord{}, ErrCatalog
	}
	return result, err
}

func (s *Service) findNamespaceTx(ctx context.Context, tx pgx.Tx, catalogID, name string) (namespaceRecord, error) {
	var result namespaceRecord
	var raw []byte
	var err error
	if s.multiTenant {
		err = tx.QueryRow(ctx, `select id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'') from public.iceberg_namespaces where tenant_id=$1 and catalog_id=$2 and name=$3 limit 1`, s.tenantID, catalogID, name).
			Scan(&result.ID, &result.CatalogID, &result.BucketName, &result.Name, &raw, &result.RemoteName)
	} else {
		err = tx.QueryRow(ctx, `select id::text,catalog_id::text,bucket_name,name,metadata,coalesce(remote_name,'') from storage.iceberg_namespaces where catalog_id=$1 and name=$2 limit 1`, catalogID, name).
			Scan(&result.ID, &result.CatalogID, &result.BucketName, &result.Name, &raw, &result.RemoteName)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return namespaceRecord{}, ErrNamespace
	}
	if err != nil {
		return namespaceRecord{}, err
	}
	result.Metadata, err = decodeJSONObject(raw)
	return result, err
}

func (s *Service) tableExistsTx(ctx context.Context, tx pgx.Tx, namespaceID, name string) (bool, error) {
	var exists bool
	var err error
	if s.multiTenant {
		err = tx.QueryRow(ctx, `select exists(select 1 from public.iceberg_tables where tenant_id=$1 and namespace_id=$2 and name=$3)`, s.tenantID, namespaceID, name).Scan(&exists)
	} else {
		err = tx.QueryRow(ctx, `select exists(select 1 from storage.iceberg_tables where namespace_id=$1 and name=$2)`, namespaceID, name).Scan(&exists)
	}
	return exists, err
}

func (s *Service) findTable(ctx context.Context, catalog, namespace, name string) (tableRecord, error) {
	var result tableRecord
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		result, err = s.findTableTx(ctx, tx, catalog, namespace, name)
		return err
	})
	return result, err
}

func (s *Service) findTableTx(ctx context.Context, tx pgx.Tx, catalog, namespace, name string) (tableRecord, error) {
	catalogRecord, err := s.findCatalogTx(ctx, tx, catalog, false)
	if err != nil {
		return tableRecord{}, err
	}
	namespaceRecord, err := s.findNamespaceTx(ctx, tx, catalogRecord.ID, namespace)
	if err != nil {
		return tableRecord{}, err
	}
	var result tableRecord
	var raw []byte
	if s.multiTenant {
		err = tx.QueryRow(ctx, `select t.catalog_id::text,t.namespace_id::text,t.bucket_name,t.name,t.location,
t.metadata_cache,coalesce(t.metadata_location,''),coalesce(t.remote_table_id,''),coalesce(t.shard_key,''),coalesce(t.shard_id,0),coalesce(n.remote_name,'')
from public.iceberg_tables t join public.iceberg_namespaces n on n.id=t.namespace_id
where t.tenant_id=$1 and t.catalog_id=$2 and t.namespace_id=$3 and t.name=$4`, s.tenantID, catalogRecord.ID, namespaceRecord.ID, name).
			Scan(&result.CatalogID, &result.NamespaceID, &result.BucketName, &result.Name, &result.DataLocation, &raw, &result.MetadataLocation, &result.RemoteTableID, &result.ShardKey, &result.ShardID, &result.RemoteNamespace)
	} else {
		err = tx.QueryRow(ctx, `select t.catalog_id::text,t.namespace_id::text,t.bucket_name,t.name,t.location,
t.metadata_cache,coalesce(t.metadata_location,''),coalesce(t.remote_table_id,''),coalesce(t.shard_key,''),coalesce(t.coordination_shard_id,0),coalesce(n.remote_name,'')
from storage.iceberg_tables t join storage.iceberg_namespaces n on n.id=t.namespace_id
where t.catalog_id=$1 and t.namespace_id=$2 and t.name=$3`, catalogRecord.ID, namespaceRecord.ID, name).
			Scan(&result.CatalogID, &result.NamespaceID, &result.BucketName, &result.Name, &result.DataLocation, &raw, &result.MetadataLocation, &result.RemoteTableID, &result.ShardKey, &result.ShardID, &result.RemoteNamespace)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return tableRecord{}, ErrTable
	}
	if err != nil {
		return tableRecord{}, err
	}
	result.Metadata, err = decodeJSONObject(raw)
	if result.RemoteNamespace == "" {
		result.RemoteNamespace = RemoteNamespaceName(s.tenantID, result.NamespaceID)
	}
	if result.ShardKey == "" {
		return tableRecord{}, errors.New("Iceberg table has no assigned shard")
	}
	return result, err
}

func parseRemoteTable(remote, fallback map[string]any) (Table, error) {
	metadata, _ := remote["metadata"].(map[string]any)
	if metadata == nil {
		metadata = cloneMap(fallback)
	}
	if metadata == nil {
		return Table{}, errors.New("remote Iceberg catalog returned no table metadata")
	}
	location, _ := remote["metadata-location"].(string)
	return Table{Metadata: metadata, Location: location}, nil
}

func namespaceResponse(tenantID string, record namespaceRecord) Namespace {
	remoteName := record.RemoteName
	if remoteName == "" {
		remoteName = RemoteNamespaceName(tenantID, record.ID)
	}
	return Namespace{Name: record.Name, Properties: record.Metadata, RemoteName: remoteName}
}

func catalogResponse(record catalogRecord) Catalog {
	// The HTTP contract exposes the bucket name as id. The UUID remains an
	// internal coordination identity, matching current native Storage.
	return Catalog{ID: record.Name, Name: record.Name, CreatedAt: record.CreatedAt, UpdatedAt: record.UpdatedAt, InternalID: record.ID}
}

func validateResourceName(name string) error {
	if len(name) < 1 || len(name) > 255 || !resourceNamePattern.MatchString(name) || strings.HasPrefix(name, "aws") || strings.HasSuffix(name, "--iceberg") || strings.HasSuffix(name, "--s3-table") || strings.HasSuffix(name, "--table-s3") {
		return ErrInvalid
	}
	return nil
}

func validBucketName(name string) bool {
	return name != "" && len(name) < 101 && strings.TrimSpace(name) == name && bucketNamePattern.MatchString(name) && !strings.HasSuffix(name, "--table-s3")
}

func enforceLimit(ctx context.Context, tx pgx.Tx, query string, limit int, resource string, args ...any) error {
	if limit < 0 {
		return nil
	}
	var count int
	if err := tx.QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return err
	}
	if count >= limit {
		return fmt.Errorf("Iceberg %s limit of %d reached", resource, limit)
	}
	return nil
}

func lockResource(ctx context.Context, tx pgx.Tx, kind, id string) error {
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, kind+":"+id)
	return err
}

func decodeJSONObject(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return map[string]any{}, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil {
		return nil, err
	}
	if result == nil {
		result = map[string]any{}
	}
	return result, nil
}

func cloneMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	result := make(map[string]any, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}

func escapeLike(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `%`, `\%`)
	return strings.ReplaceAll(value, `_`, `\_`)
}

func normalizeCatalogWrite(err error) error {
	if isUniqueViolation(err) {
		return ErrCatalogExists
	}
	return err
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}
