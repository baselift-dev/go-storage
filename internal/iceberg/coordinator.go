package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

const (
	icebergResourceKind = "iceberg-table"
	// CreateTable may make create-namespace, create-table and an ambiguity
	// fact-check request sequentially. Each remote request has a one-minute
	// timeout, so the native one-minute default is too short once those calls
	// are correctly moved outside the PostgreSQL transaction.
	defaultLease   = 5 * time.Minute
	upgradeEventID = "sync-iceberg-catalog-ids"
)

// TableResource is the stable identity used by native Storage for an Iceberg
// shard reservation. Names are deliberately not sufficient: catalog and
// namespace UUIDs keep the identity stable across display-name changes.
type TableResource struct {
	CatalogID   string
	NamespaceID string
	TableName   string
}

// Reservation describes a pending or confirmed slot in public.shard_slots.
type Reservation struct {
	ID             string
	ShardID        int64
	ShardKey       string
	SlotNo         int
	LeaseExpiresAt time.Time
}

// CatalogIdentity is the tenant-database side of the multitenant catalog-ID
// upgrade. TenantID is attached by TenantCatalogIdentities.
type CatalogIdentity struct {
	ID       string
	Name     string
	TenantID string
}

// DeletionQueue is implemented by queue.Queue without making the Iceberg
// package depend on the queue package. The bool reports whether cleanup was
// persisted in the control transaction; a dedicated queue database returns
// false and receives the same intent immediately after commit.
type DeletionQueue interface {
	EnqueueDeleteIcebergResourcesTx(context.Context, pgx.Tx, string, string) (bool, error)
	EnqueueDeleteIcebergResources(context.Context, string, string) error
}

type coordinatorRemote interface {
	listNamespaces(context.Context, string) ([]string, error)
	listTables(context.Context, string, string) ([]string, error)
	loadTable(context.Context, string, string, string) (remoteTableState, error)
	dropTable(context.Context, string, string, string) error
	dropNamespace(context.Context, string, string) error
}

type remoteTableState struct {
	Name             string
	Location         string
	MetadataLocation string
	RemoteTableID    string
	Metadata         json.RawMessage
}

// Coordinator owns durable Iceberg resource coordination. controlDB is always
// the database containing public.shard*. In multitenant mode it also contains
// public.iceberg_*; tenantDB is optional and is used only for the matching
// tenant's storage.buckets_analytics record. In single-tenant mode metadata is
// in controlDB's storage schema and tenantDB is ignored.
type Coordinator struct {
	control  *database.Pool
	tenant   *database.Pool
	cfg      config.Config
	tenantID string
	shards   []string
	remote   coordinatorRemote
}

// NewCoordinator validates the complete external-Catalog configuration. Queue
// jobs must fail and retry on absent configuration instead of completing after
// a silent local-only fallback.
func NewCoordinator(controlDB, tenantDB *database.Pool, cfg config.Config, tenantID string) (*Coordinator, error) {
	if controlDB == nil {
		return nil, errors.New("Iceberg coordinator control database is required")
	}
	if !cfg.IcebergEnabled {
		return nil, errors.New("ICEBERG_ENABLED=true is required for Iceberg coordination")
	}
	if strings.TrimSpace(cfg.IcebergCatalogURL) == "" {
		return nil, errors.New("ICEBERG_CATALOG_URL is required for Iceberg coordination")
	}
	authType := strings.ToLower(strings.TrimSpace(cfg.IcebergCatalogAuthType))
	if authType == "" {
		authType = "sigv4"
	}
	if authType == "token" && strings.TrimSpace(cfg.IcebergCatalogToken) == "" {
		return nil, errors.New("ICEBERG_CATALOG_AUTH_TOKEN is required when ICEBERG_CATALOG_AUTH_TYPE=token")
	}
	remote, err := newRemote(cfg)
	if err != nil {
		return nil, err
	}
	if remote == nil {
		return nil, errors.New("external Iceberg catalog is required for coordination")
	}
	shards := configuredShards(cfg)
	if len(shards) == 0 {
		return nil, errors.New("ICEBERG_SHARDS or ICEBERG_WAREHOUSE is required for Iceberg coordination")
	}
	return &Coordinator{
		control:  controlDB,
		tenant:   tenantDB,
		cfg:      cfg,
		tenantID: strings.TrimSpace(tenantID),
		shards:   shards,
		remote:   &remoteCoordinatorClient{client: remote},
	}, nil
}

// NewCatalogIDCoordinator builds the database-only portion of the Iceberg
// coordinator. The catalog-ID upgrade predates and is independent from remote
// REST calls, so requiring Catalog credentials here would make a mandatory
// startup upgrade fail for installations where Iceberg is disabled.
func NewCatalogIDCoordinator(controlDB, tenantDB *database.Pool, cfg config.Config, tenantID string) (*Coordinator, error) {
	if controlDB == nil {
		return nil, errors.New("Iceberg coordinator control database is required")
	}
	return &Coordinator{
		control:  controlDB,
		tenant:   tenantDB,
		cfg:      cfg,
		tenantID: strings.TrimSpace(tenantID),
		shards:   configuredShards(cfg),
	}, nil
}

func configuredShards(cfg config.Config) []string {
	seen := make(map[string]struct{})
	result := make([]string, 0, len(cfg.IcebergShards)+1)
	for _, shard := range cfg.IcebergShards {
		shard = strings.TrimSpace(shard)
		if shard == "" {
			continue
		}
		if _, ok := seen[shard]; ok {
			continue
		}
		seen[shard] = struct{}{}
		result = append(result, shard)
	}
	if len(result) == 0 {
		if shard := strings.TrimSpace(cfg.IcebergWarehouse); shard != "" {
			result = append(result, shard)
		}
	}
	sort.Strings(result)
	return result
}

func (c *Coordinator) effectiveTenantID() string {
	if c.tenantID != "" {
		return c.tenantID
	}
	if !c.cfg.MultiTenant {
		if tenantID := strings.TrimSpace(c.cfg.TenantID); tenantID != "" {
			return tenantID
		}
		return "default"
	}
	return ""
}

// RemoteNamespaceName is the reversible namespace mapping used by native
// Storage and by the reconciler.
func RemoteNamespaceName(tenantID, namespaceID string) string {
	return strings.TrimSpace(tenantID) + "_" + strings.ReplaceAll(namespaceID, "-", "_")
}

func (r TableResource) validate() error {
	if _, err := uuid.Parse(strings.TrimSpace(r.CatalogID)); err != nil {
		return errors.New("catalog ID must be a UUID")
	}
	if _, err := uuid.Parse(strings.TrimSpace(r.NamespaceID)); err != nil {
		return errors.New("namespace ID must be a UUID")
	}
	if strings.TrimSpace(r.TableName) == "" {
		return errors.New("table name is required")
	}
	return nil
}

func (r TableResource) resourceID() string {
	return icebergResourceKind + "::" + r.CatalogID + "::" + r.NamespaceID + "/" + r.TableName
}

// ReserveTable creates a leased pending reservation. Callers that already own
// the metadata transaction should use ReserveTableTx so reservation and local
// metadata can commit or roll back together.
func (c *Coordinator) ReserveTable(ctx context.Context, resource TableResource) (Reservation, error) {
	var result Reservation
	err := c.control.Super(ctx, func(tx pgx.Tx) error {
		var err error
		result, err = c.ReserveTableTx(ctx, tx, resource)
		return err
	})
	return result, err
}

func (c *Coordinator) ReserveTableTx(ctx context.Context, tx pgx.Tx, resource TableResource) (Reservation, error) {
	if tx == nil {
		return Reservation{}, errors.New("reservation transaction is required")
	}
	if err := resource.validate(); err != nil {
		return Reservation{}, err
	}
	tenantID := c.effectiveTenantID()
	if tenantID == "" {
		return Reservation{}, errors.New("tenant ID is required for an Iceberg reservation")
	}
	resourceID := resource.resourceID()
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
		return Reservation{}, err
	}
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext($1)::bigint)", resourceID); err != nil {
		return Reservation{}, err
	}
	if err := c.ensureConfiguredShardsTx(ctx, tx); err != nil {
		return Reservation{}, err
	}

	var existing Reservation
	var status, existingResource string
	var leaseValid bool
	err := tx.QueryRow(ctx, `
select r.id::text,r.shard_id,s.shard_key,r.slot_no,r.lease_expires_at,r.status,r.resource_id,
       r.lease_expires_at>now()
from public.shard_reservation r
join public.shard s on s.id=r.shard_id
where r.tenant_id=$1 and r.kind=$2 and r.resource_id=$3
limit 1 for update`, tenantID, icebergResourceKind, resourceID).
		Scan(&existing.ID, &existing.ShardID, &existing.ShardKey, &existing.SlotNo, &existing.LeaseExpiresAt, &status, &existingResource, &leaseValid)
	if err == nil {
		if status == "confirmed" || (status == "pending" && leaseValid) {
			return existing, nil
		}
		if _, err := tx.Exec(ctx, "delete from public.shard_reservation where id=$1", existing.ID); err != nil {
			return Reservation{}, err
		}
		if _, err := tx.Exec(ctx, `update public.shard_slots set tenant_id=null,resource_id=null where shard_id=$1 and slot_no=$2`, existing.ShardID, existing.SlotNo); err != nil {
			return Reservation{}, err
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, err
	}

	var shardID int64
	var shardKey string
	err = tx.QueryRow(ctx, `
with candidates as (
  select s.id,s.shard_key,s.capacity,s.next_slot,
         greatest((s.capacity-s.next_slot)+coalesce((
           select count(*) from public.shard_slots sl
           where sl.shard_id=s.id and sl.resource_id is null
             and not exists (
               select 1 from public.shard_reservation sr
               where sr.shard_id=sl.shard_id and sr.slot_no=sl.slot_no
                 and sr.status='pending' and sr.lease_expires_at>now()
             )
         ),0),0) as free_capacity
  from public.shard s
  where s.kind=$1 and s.status='active'
  for update
)
select id,shard_key from candidates
where free_capacity>0
order by free_capacity asc,shard_key asc
limit 1`, icebergResourceKind).Scan(&shardID, &shardKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, errors.New("no active Iceberg shard has remaining capacity")
	}
	if err != nil {
		return Reservation{}, err
	}

	var slotNo int
	err = tx.QueryRow(ctx, `
with pick as (
  select sl.slot_no from public.shard_slots sl
  where sl.shard_id=$1 and sl.resource_id is null
    and not exists (
      select 1 from public.shard_reservation sr
      where sr.shard_id=sl.shard_id and sr.slot_no=sl.slot_no
        and sr.status='pending' and sr.lease_expires_at>now()
    )
  order by sl.slot_no limit 1 for update skip locked
)
update public.shard_slots sl set tenant_id=$2
from pick where sl.shard_id=$1 and sl.slot_no=pick.slot_no
returning sl.slot_no`, shardID, tenantID).Scan(&slotNo)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `
update public.shard set next_slot=next_slot+1
where id=$1 and status='active' and next_slot<capacity
returning next_slot-1`, shardID).Scan(&slotNo)
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, errors.New("selected Iceberg shard has no remaining capacity")
		}
		if err != nil {
			return Reservation{}, err
		}
		if _, err := tx.Exec(ctx, `insert into public.shard_slots(shard_id,slot_no,tenant_id) values($1,$2,$3)`, shardID, slotNo, tenantID); err != nil {
			return Reservation{}, err
		}
	} else if err != nil {
		return Reservation{}, err
	}

	if _, err := tx.Exec(ctx, `
delete from public.shard_reservation
where shard_id=$1 and slot_no=$2
  and (status in ('cancelled','expired') or (status='pending' and lease_expires_at<=now()))`, shardID, slotNo); err != nil {
		return Reservation{}, err
	}
	reservationID := uuid.NewString()
	var expires time.Time
	err = tx.QueryRow(ctx, `
insert into public.shard_reservation(id,kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
values($1,$2,$3,$4,$5,$6,'pending',now()+($7::bigint*interval '1 millisecond'))
returning lease_expires_at`, reservationID, icebergResourceKind, tenantID, resourceID, shardID, slotNo, defaultLease.Milliseconds()).Scan(&expires)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Reservation{}, fmt.Errorf("Iceberg resource already has a reservation: %w", err)
		}
		return Reservation{}, err
	}
	return Reservation{ID: reservationID, ShardID: shardID, ShardKey: shardKey, SlotNo: slotNo, LeaseExpiresAt: expires}, nil
}

func (c *Coordinator) ConfirmReservation(ctx context.Context, reservationID string, resource TableResource) error {
	return c.control.Super(ctx, func(tx pgx.Tx) error {
		return c.ConfirmReservationTx(ctx, tx, reservationID, resource)
	})
}

func (c *Coordinator) ConfirmReservationTx(ctx context.Context, tx pgx.Tx, reservationID string, resource TableResource) error {
	if tx == nil {
		return errors.New("reservation transaction is required")
	}
	if _, err := uuid.Parse(reservationID); err != nil {
		return errors.New("reservation ID must be a UUID")
	}
	if err := resource.validate(); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
		return err
	}
	tenantID := c.effectiveTenantID()
	resourceID := resource.resourceID()
	var status, storedResource string
	var shardID int64
	var slotNo int
	var expires time.Time
	var leaseValid bool
	err := tx.QueryRow(ctx, `
select status,resource_id,shard_id,slot_no,lease_expires_at,lease_expires_at>now()
from public.shard_reservation where id=$1 and tenant_id=$2 for update`, reservationID, tenantID).
		Scan(&status, &storedResource, &shardID, &slotNo, &expires, &leaseValid)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("Iceberg reservation not found")
	}
	if err != nil {
		return err
	}
	if storedResource != resourceID {
		return errors.New("Iceberg reservation resource does not match")
	}
	if status == "confirmed" {
		return nil
	}
	if status != "pending" {
		return fmt.Errorf("Iceberg reservation has invalid status %q", status)
	}
	if !leaseValid {
		return errors.New("Iceberg reservation lease expired")
	}
	tag, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=$3,resource_id=$4
where shard_id=$1 and slot_no=$2`, shardID, slotNo, tenantID, resourceID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("Iceberg reservation slot not found")
	}
	_, err = tx.Exec(ctx, `update public.shard_reservation set status='confirmed' where id=$1 and status='pending'`, reservationID)
	return err
}

func (c *Coordinator) CancelReservation(ctx context.Context, reservationID string) error {
	return c.control.Super(ctx, func(tx pgx.Tx) error {
		return c.CancelReservationTx(ctx, tx, reservationID)
	})
}

func (c *Coordinator) CancelReservationTx(ctx context.Context, tx pgx.Tx, reservationID string) error {
	if tx == nil {
		return errors.New("reservation transaction is required")
	}
	if _, err := uuid.Parse(reservationID); err != nil {
		return errors.New("reservation ID must be a UUID")
	}
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `update public.shard_reservation set status='cancelled' where id=$1 and status='pending'`, reservationID)
	return err
}

func (c *Coordinator) FreeTable(ctx context.Context, shardID int64, resource TableResource) error {
	return c.control.Super(ctx, func(tx pgx.Tx) error {
		return c.FreeTableTx(ctx, tx, shardID, resource)
	})
}

func (c *Coordinator) FreeTableTx(ctx context.Context, tx pgx.Tx, shardID int64, resource TableResource) error {
	if tx == nil {
		return errors.New("reservation transaction is required")
	}
	if err := resource.validate(); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
		return err
	}
	tenantID := c.effectiveTenantID()
	if tenantID == "" {
		return errors.New("tenant ID is required to free an Iceberg resource")
	}
	resourceID := resource.resourceID()
	if _, err := tx.Exec(ctx, `
delete from public.shard_reservation
where tenant_id=$1 and kind=$2 and resource_id=$3 and ($4::bigint=0 or shard_id=$4)`, tenantID, icebergResourceKind, resourceID, shardID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=null,resource_id=null
where tenant_id=$1 and resource_id=$2 and ($3::bigint=0 or shard_id=$3)`, tenantID, resourceID, shardID)
	return err
}

func (c *Coordinator) ensureConfiguredShardsTx(ctx context.Context, tx pgx.Tx) error {
	for _, shard := range c.shards {
		if _, err := tx.Exec(ctx, `
insert into public.shard(kind,shard_key,capacity,status,next_slot)
values($1,$2,10000,'active',0)
on conflict(kind,shard_key) do nothing`, icebergResourceKind, shard); err != nil {
			return err
		}
	}
	return nil
}

type coordinatorCatalogState struct {
	ID         string
	Name       string
	TenantID   string
	DeletedAt  *time.Time
	Namespaces []coordinatorNamespaceState
}

type coordinatorNamespaceState struct {
	ID         string
	CatalogID  string
	Name       string
	RemoteName string
	Tables     []coordinatorTableState
}

type coordinatorTableState struct {
	ID               string
	CatalogID        string
	NamespaceID      string
	Name             string
	Location         string
	Metadata         json.RawMessage
	MetadataLocation string
	RemoteTableID    string
	ShardKey         string
	ShardID          int64
	TenantID         string
}

// DeleteCatalog performs the durable worker side of catalog deletion. The API
// must mark the catalog deleted and enqueue the job in one transaction first.
// All remote operations tolerate 404, so a crash after a remote delete but
// before the local commit is safe to retry.
func (c *Coordinator) DeleteCatalog(ctx context.Context, catalogID string) error {
	if _, err := uuid.Parse(catalogID); err != nil {
		return errors.New("catalog ID must be a UUID")
	}
	if c.cfg.MultiTenant {
		if c.effectiveTenantID() == "" {
			return errors.New("tenant ID is required for multitenant catalog deletion")
		}
		if c.tenant == nil {
			return errors.New("tenant database is required for multitenant catalog deletion")
		}
	}

	// Phase one snapshots the already soft-deleted catalog, then performs the
	// non-transactional remote cleanup. A crash here is harmless because every
	// remote delete treats 404 as success and no local ownership is released.
	var snapshot coordinatorCatalogState
	var found bool
	err := c.control.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1,0))", "catalog:"+catalogID); err != nil {
			return err
		}
		var err error
		snapshot, found, err = c.loadCatalogStateTx(ctx, tx, catalogID, true)
		if err != nil {
			return err
		}
		if !found {
			return nil
		}
		if snapshot.DeletedAt == nil {
			return fmt.Errorf("catalog %s is not marked for deletion", catalogID)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if found {
		if err := c.cleanupRemoteCatalog(ctx, snapshot); err != nil {
			return err
		}
	}
	if c.cfg.MultiTenant {
		// The tenant copy is removed before the control-plane tombstone. If the
		// process crashes between databases, the durable control tombstone remains
		// discoverable by the recovery scanner and this delete is safe to repeat.
		if err := c.tenant.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "delete from storage.buckets_analytics where id=$1", catalogID)
			return err
		}); err != nil {
			return fmt.Errorf("delete tenant analytics bucket %s: %w", catalogID, err)
		}
	}
	if found {

		// Phase two locks and reloads the local rows before releasing slots. If a
		// request that started before the soft-delete committed a new namespace or
		// table during phase one, leave all metadata intact and retry from a fresh
		// snapshot instead of stranding an unvisited remote resource.
		err = c.control.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1,0))", "catalog:"+catalogID); err != nil {
				return err
			}
			current, stillFound, err := c.loadCatalogStateTx(ctx, tx, catalogID, true)
			if err != nil {
				return err
			}
			if !stillFound {
				return nil
			}
			if current.DeletedAt == nil {
				return fmt.Errorf("catalog %s is no longer marked for deletion", catalogID)
			}
			if catalogCleanupFingerprint(current) != catalogCleanupFingerprint(snapshot) {
				return fmt.Errorf("catalog %s metadata changed during remote cleanup; retry required", catalogID)
			}
			if err := c.releaseCatalogReservationsTx(ctx, tx, current); err != nil {
				return err
			}
			return c.deleteCatalogMetadataTx(ctx, tx, current)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func catalogCleanupFingerprint(state coordinatorCatalogState) string {
	var value strings.Builder
	value.WriteString(state.ID)
	value.WriteByte(0)
	value.WriteString(state.TenantID)
	for _, namespace := range state.Namespaces {
		value.WriteByte(0)
		value.WriteString(namespace.ID)
		value.WriteByte(0)
		value.WriteString(namespace.RemoteName)
		for _, table := range namespace.Tables {
			value.WriteByte(0)
			value.WriteString(table.ID)
			value.WriteByte(0)
			value.WriteString(table.Name)
			value.WriteByte(0)
			value.WriteString(table.ShardKey)
		}
	}
	return value.String()
}

func (c *Coordinator) loadCatalogStateTx(ctx context.Context, tx pgx.Tx, catalogID string, includeDeleted bool) (coordinatorCatalogState, bool, error) {
	state := coordinatorCatalogState{}
	var err error
	if c.cfg.MultiTenant {
		query := `select id::text,name,tenant_id,deleted_at from public.iceberg_catalogs where id=$1 and tenant_id=$2`
		if !includeDeleted {
			query += " and deleted_at is null"
		}
		err = tx.QueryRow(ctx, query, catalogID, c.effectiveTenantID()).Scan(&state.ID, &state.Name, &state.TenantID, &state.DeletedAt)
	} else {
		query := `select id::text,name,deleted_at from storage.buckets_analytics where id=$1`
		if !includeDeleted {
			query += " and deleted_at is null"
		}
		state.TenantID = c.effectiveTenantID()
		err = tx.QueryRow(ctx, query, catalogID).Scan(&state.ID, &state.Name, &state.DeletedAt)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return state, false, nil
	}
	if err != nil {
		return state, false, err
	}

	var rows pgx.Rows
	if c.cfg.MultiTenant {
		rows, err = tx.Query(ctx, `
select id::text,name,coalesce(remote_name,'')
from public.iceberg_namespaces
where catalog_id=$1 and tenant_id=$2
order by id`, state.ID, state.TenantID)
	} else {
		rows, err = tx.Query(ctx, `
select id::text,name,coalesce(remote_name,'')
from storage.iceberg_namespaces
where catalog_id=$1
order by id`, state.ID)
	}
	if err != nil {
		return state, false, err
	}
	for rows.Next() {
		var namespace coordinatorNamespaceState
		namespace.CatalogID = state.ID
		if err := rows.Scan(&namespace.ID, &namespace.Name, &namespace.RemoteName); err != nil {
			rows.Close()
			return state, false, err
		}
		if namespace.RemoteName == "" {
			namespace.RemoteName = RemoteNamespaceName(state.TenantID, namespace.ID)
		}
		state.Namespaces = append(state.Namespaces, namespace)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return state, false, err
	}
	rows.Close()

	namespaceByID := make(map[string]*coordinatorNamespaceState, len(state.Namespaces))
	for i := range state.Namespaces {
		namespaceByID[state.Namespaces[i].ID] = &state.Namespaces[i]
	}
	if c.cfg.MultiTenant {
		rows, err = tx.Query(ctx, `
select id::text,namespace_id::text,name,location,coalesce(metadata_cache,'{}'::jsonb),
       coalesce(metadata_location,''),coalesce(remote_table_id,''),coalesce(shard_key,''),coalesce(shard_id,0)
from public.iceberg_tables
where catalog_id=$1 and tenant_id=$2
order by id`, state.ID, state.TenantID)
	} else {
		rows, err = tx.Query(ctx, `
select id::text,namespace_id::text,name,location,coalesce(metadata_cache,'{}'::jsonb),
       coalesce(metadata_location,''),coalesce(remote_table_id,''),coalesce(shard_key,''),coalesce(coordination_shard_id,0)
from storage.iceberg_tables
where catalog_id=$1
order by id`, state.ID)
	}
	if err != nil {
		return state, false, err
	}
	defer rows.Close()
	for rows.Next() {
		table := coordinatorTableState{CatalogID: state.ID, TenantID: state.TenantID}
		if err := rows.Scan(&table.ID, &table.NamespaceID, &table.Name, &table.Location, &table.Metadata,
			&table.MetadataLocation, &table.RemoteTableID, &table.ShardKey, &table.ShardID); err != nil {
			return state, false, err
		}
		if namespace := namespaceByID[table.NamespaceID]; namespace != nil {
			namespace.Tables = append(namespace.Tables, table)
		}
	}
	return state, true, rows.Err()
}

func (c *Coordinator) cleanupRemoteCatalog(ctx context.Context, state coordinatorCatalogState) error {
	for _, namespace := range state.Namespaces {
		shards := append([]string(nil), c.shards...)
		for _, table := range namespace.Tables {
			if table.ShardKey != "" {
				shards = append(shards, table.ShardKey)
			}
		}
		shards = uniqueSorted(shards)
		for _, shard := range shards {
			tables, err := c.remote.listTables(ctx, shard, namespace.RemoteName)
			if isRemoteNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("list remote tables for %s/%s: %w", shard, namespace.RemoteName, err)
			}
			for _, table := range tables {
				if err := c.remote.dropTable(ctx, shard, namespace.RemoteName, table); err != nil && !isRemoteNotFound(err) {
					return fmt.Errorf("delete remote table %s/%s/%s: %w", shard, namespace.RemoteName, table, err)
				}
			}
			remaining, err := c.remote.listTables(ctx, shard, namespace.RemoteName)
			if isRemoteNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("verify remote namespace %s/%s: %w", shard, namespace.RemoteName, err)
			}
			if len(remaining) != 0 {
				return fmt.Errorf("remote namespace %s/%s is not empty after cleanup", shard, namespace.RemoteName)
			}
			if err := c.remote.dropNamespace(ctx, shard, namespace.RemoteName); err != nil && !isRemoteNotFound(err) {
				return fmt.Errorf("delete remote namespace %s/%s: %w", shard, namespace.RemoteName, err)
			}
		}
	}
	return nil
}

func (c *Coordinator) releaseCatalogReservationsTx(ctx context.Context, tx pgx.Tx, state coordinatorCatalogState) error {
	prefix := icebergResourceKind + "::" + state.ID + "::%"
	if _, err := tx.Exec(ctx, `
delete from public.shard_reservation
where kind=$1 and tenant_id=$2 and resource_id like $3`, icebergResourceKind, state.TenantID, prefix); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=null,resource_id=null
where tenant_id=$1 and resource_id like $2`, state.TenantID, prefix)
	return err
}

func (c *Coordinator) deleteCatalogMetadataTx(ctx context.Context, tx pgx.Tx, state coordinatorCatalogState) error {
	if c.cfg.MultiTenant {
		if _, err := tx.Exec(ctx, `delete from public.iceberg_tables where catalog_id=$1 and tenant_id=$2`, state.ID, state.TenantID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `delete from public.iceberg_namespaces where catalog_id=$1 and tenant_id=$2`, state.ID, state.TenantID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `delete from public.iceberg_catalogs where id=$1 and tenant_id=$2 and deleted_at is not null`, state.ID, state.TenantID)
		return err
	}
	if _, err := tx.Exec(ctx, `delete from storage.iceberg_tables where catalog_id=$1`, state.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `delete from storage.iceberg_namespaces where catalog_id=$1`, state.ID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `delete from storage.buckets_analytics where id=$1 and deleted_at is not null`, state.ID)
	return err
}

func uniqueSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		result = append(result, value)
	}
	sort.Strings(result)
	return result
}

type discoveredRemoteTable struct {
	CatalogID   string
	CatalogName string
	NamespaceID string
	RemoteName  string
	TableName   string
	TenantID    string
	ShardKey    string
	State       remoteTableState
}

// Reconcile compares every locally-owned namespace with the configured remote
// shards. It removes local rows missing remotely, imports remote rows missing
// locally, refreshes locations/IDs, and finally rebuilds shard allocations from
// the resulting metastore. Unknown remote namespaces are intentionally ignored:
// without a matching local UUID there is no safe tenant/catalog attribution.
func (c *Coordinator) Reconcile(ctx context.Context) error {
	if err := c.control.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
			return err
		}
		if err := c.ensureConfiguredShardsTx(ctx, tx); err != nil {
			return err
		}
		return c.backfillTableShardsTx(ctx, tx)
	}); err != nil {
		return fmt.Errorf("prepare Iceberg shards for reconciliation: %w", err)
	}

	catalogs, err := c.loadActiveCatalogStates(ctx)
	if err != nil {
		return err
	}
	type namespaceOwner struct {
		Catalog   coordinatorCatalogState
		Namespace coordinatorNamespaceState
	}
	namespaceOwners := make(map[string]namespaceOwner)
	shards := append([]string(nil), c.shards...)
	localTables := make(map[string]coordinatorTableState)
	for _, catalog := range catalogs {
		for _, namespace := range catalog.Namespaces {
			if existing, duplicate := namespaceOwners[namespace.RemoteName]; duplicate &&
				(existing.Catalog.ID != catalog.ID || existing.Namespace.ID != namespace.ID) {
				return fmt.Errorf("remote Iceberg namespace %q is owned by multiple local namespaces", namespace.RemoteName)
			}
			namespaceOwners[namespace.RemoteName] = namespaceOwner{Catalog: catalog, Namespace: namespace}
			for _, table := range namespace.Tables {
				if table.ShardKey == "" {
					return fmt.Errorf("local Iceberg table %s has no shard key after backfill", table.ID)
				}
				shards = append(shards, table.ShardKey)
				localTables[remoteTableKey(table.ShardKey, namespace.RemoteName, table.Name)] = table
			}
		}
	}
	activeShards, err := c.activeShardKeys(ctx)
	if err != nil {
		return err
	}
	shards = append(shards, activeShards...)
	shards = uniqueSorted(shards)

	discovered := make(map[string]discoveredRemoteTable)
	logicalRemoteTables := make(map[string]string)
	emptyNamespaces := make([]struct{ shard, namespace string }, 0)
	for _, shard := range shards {
		namespaces, err := c.remote.listNamespaces(ctx, shard)
		if err != nil {
			return fmt.Errorf("list Iceberg namespaces on shard %s: %w", shard, err)
		}
		for _, remoteNamespace := range namespaces {
			owner, owned := namespaceOwners[remoteNamespace]
			if !owned {
				continue
			}
			tableNames, err := c.remote.listTables(ctx, shard, remoteNamespace)
			if isRemoteNotFound(err) {
				continue
			}
			if err != nil {
				return fmt.Errorf("list Iceberg tables in %s/%s: %w", shard, remoteNamespace, err)
			}
			if len(tableNames) == 0 {
				emptyNamespaces = append(emptyNamespaces, struct{ shard, namespace string }{shard, remoteNamespace})
				continue
			}
			for _, tableName := range tableNames {
				state, err := c.remote.loadTable(ctx, shard, remoteNamespace, tableName)
				if isRemoteNotFound(err) {
					continue
				}
				if err != nil {
					return fmt.Errorf("load Iceberg table %s/%s/%s: %w", shard, remoteNamespace, tableName, err)
				}
				key := remoteTableKey(shard, remoteNamespace, tableName)
				logicalKey := owner.Catalog.TenantID + "\x00" + owner.Catalog.ID + "\x00" + owner.Namespace.ID + "\x00" + tableName
				if existing, duplicate := logicalRemoteTables[logicalKey]; duplicate && existing != key {
					return fmt.Errorf("Iceberg table %s exists on multiple shards (%s and %s)", tableName, displayRemoteTableKey(existing), displayRemoteTableKey(key))
				}
				logicalRemoteTables[logicalKey] = key
				discovered[key] = discoveredRemoteTable{
					CatalogID:   owner.Catalog.ID,
					CatalogName: owner.Catalog.Name,
					NamespaceID: owner.Namespace.ID,
					RemoteName:  remoteNamespace,
					TableName:   tableName,
					TenantID:    owner.Catalog.TenantID,
					ShardKey:    shard,
					State:       state,
				}
			}
		}
	}
	if err := c.refreshDiscoveredTables(ctx, discovered); err != nil {
		return err
	}

	deleteIDs := make([]string, 0)
	for key, table := range localTables {
		if _, exists := discovered[key]; exists {
			continue
		}
		// List endpoints can be stale or eventually consistent. Never delete
		// a local mapping (and release its shard reservation) from a single
		// list omission; confirm the exact known table returns authoritative
		// 404 first.
		parts := strings.Split(key, "\x00")
		if len(parts) != 3 {
			return fmt.Errorf("invalid local Iceberg reconciliation key")
		}
		state, loadErr := c.remote.loadTable(ctx, parts[0], parts[1], parts[2])
		if isRemoteNotFound(loadErr) {
			deleteIDs = append(deleteIDs, table.ID)
			continue
		}
		if loadErr != nil {
			return fmt.Errorf("confirm missing Iceberg table %s: %w", displayRemoteTableKey(key), loadErr)
		}
		owner, ok := namespaceOwners[parts[1]]
		if !ok {
			return fmt.Errorf("local Iceberg namespace %q has no reconciliation owner", parts[1])
		}
		discovered[key] = discoveredRemoteTable{
			CatalogID: owner.Catalog.ID, CatalogName: owner.Catalog.Name,
			NamespaceID: owner.Namespace.ID, RemoteName: parts[1], TableName: parts[2],
			TenantID: table.TenantID, ShardKey: parts[0], State: state,
		}
	}
	sort.Strings(deleteIDs)

	if err := c.control.Super(ctx, func(tx pgx.Tx) error {
		if err := lockReconcileNamespacesTx(ctx, tx, catalogs); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
			return err
		}
		current, err := c.loadActiveCatalogStatesTx(ctx, tx)
		if err != nil {
			return err
		}
		if reconcileStateFingerprint(current) != reconcileStateFingerprint(catalogs) {
			return errors.New("local Iceberg metadata changed during remote reconciliation; retry required")
		}
		if err := c.deleteLocalTablesTx(ctx, tx, deleteIDs); err != nil {
			return err
		}
		keys := make([]string, 0, len(discovered))
		for key := range discovered {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if err := c.upsertDiscoveredTableTx(ctx, tx, discovered[key]); err != nil {
				return err
			}
		}
		return c.rebuildShardAssignmentsTx(ctx, tx)
	}); err != nil {
		return fmt.Errorf("apply Iceberg reconciliation: %w", err)
	}

	for _, empty := range emptyNamespaces {
		if err := c.remote.dropNamespace(ctx, empty.shard, empty.namespace); err != nil && !isRemoteNotFound(err) {
			return fmt.Errorf("delete empty remote namespace %s/%s: %w", empty.shard, empty.namespace, err)
		}
	}
	return nil
}

func remoteTableKey(shard, namespace, table string) string {
	return shard + "\x00" + namespace + "\x00" + table
}

// Remote table keys use NUL delimiters internally so arbitrary path-like
// component values cannot collide. Never expose that representation in an
// error: PostgreSQL jsonb cannot store U+0000 in the queue failure payload.
func displayRemoteTableKey(key string) string {
	return strings.ReplaceAll(key, "\x00", "/")
}

func (c *Coordinator) refreshDiscoveredTables(ctx context.Context, discovered map[string]discoveredRemoteTable) error {
	keys := make([]string, 0, len(discovered))
	for key := range discovered {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		table := discovered[key]
		state, err := c.remote.loadTable(ctx, table.ShardKey, table.RemoteName, table.TableName)
		if isRemoteNotFound(err) {
			delete(discovered, key)
			continue
		}
		if err != nil {
			return fmt.Errorf("refresh Iceberg table %s: %w", displayRemoteTableKey(key), err)
		}
		table.State = state
		discovered[key] = table
	}
	return nil
}

func lockReconcileNamespacesTx(ctx context.Context, tx pgx.Tx, catalogs []coordinatorCatalogState) error {
	locks := make([]string, 0)
	for _, catalog := range catalogs {
		for _, namespace := range catalog.Namespaces {
			locks = append(locks, "namespace:"+catalog.TenantID+":"+namespace.ID)
		}
	}
	locks = uniqueSorted(locks)
	for _, lock := range locks {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, lock); err != nil {
			return err
		}
	}
	return nil
}

func reconcileStateFingerprint(catalogs []coordinatorCatalogState) string {
	var value strings.Builder
	for _, catalog := range catalogs {
		value.WriteString(catalog.ID)
		value.WriteByte(0)
		value.WriteString(catalog.Name)
		value.WriteByte(0)
		value.WriteString(catalog.TenantID)
		for _, namespace := range catalog.Namespaces {
			value.WriteByte(0)
			value.WriteString(namespace.ID)
			value.WriteByte(0)
			value.WriteString(namespace.Name)
			value.WriteByte(0)
			value.WriteString(namespace.RemoteName)
			for _, table := range namespace.Tables {
				value.WriteByte(0)
				value.WriteString(table.ID)
				value.WriteByte(0)
				value.WriteString(table.Name)
				value.WriteByte(0)
				value.WriteString(table.Location)
				value.WriteByte(0)
				value.Write(table.Metadata)
				value.WriteByte(0)
				value.WriteString(table.MetadataLocation)
				value.WriteByte(0)
				value.WriteString(table.RemoteTableID)
				value.WriteByte(0)
				value.WriteString(table.ShardKey)
				value.WriteByte(0)
				_, _ = fmt.Fprintf(&value, "%d", table.ShardID)
			}
		}
	}
	return value.String()
}

func (c *Coordinator) activeShardKeys(ctx context.Context) ([]string, error) {
	result := []string{}
	err := c.control.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select shard_key from public.shard where kind=$1 and status='active' order by shard_key`, icebergResourceKind)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var shard string
			if err := rows.Scan(&shard); err != nil {
				return err
			}
			result = append(result, shard)
		}
		return rows.Err()
	})
	return result, err
}

func (c *Coordinator) loadActiveCatalogStates(ctx context.Context) ([]coordinatorCatalogState, error) {
	var states []coordinatorCatalogState
	err := c.control.Super(ctx, func(tx pgx.Tx) error {
		var err error
		states, err = c.loadActiveCatalogStatesTx(ctx, tx)
		return err
	})
	return states, err
}

func (c *Coordinator) loadActiveCatalogStatesTx(ctx context.Context, tx pgx.Tx) ([]coordinatorCatalogState, error) {
	states := []coordinatorCatalogState{}
	var rows pgx.Rows
	var err error
	if c.cfg.MultiTenant {
		if c.effectiveTenantID() == "" {
			rows, err = tx.Query(ctx, `select id::text,tenant_id from public.iceberg_catalogs where deleted_at is null order by tenant_id,id`)
		} else {
			rows, err = tx.Query(ctx, `select id::text,tenant_id from public.iceberg_catalogs where deleted_at is null and tenant_id=$1 order by id`, c.effectiveTenantID())
		}
	} else {
		rows, err = tx.Query(ctx, `select id::text,$1::text from storage.buckets_analytics where deleted_at is null order by id`, c.effectiveTenantID())
	}
	if err != nil {
		return nil, err
	}
	type catalogKey struct{ ID, TenantID string }
	keys := []catalogKey{}
	for rows.Next() {
		var key catalogKey
		if err := rows.Scan(&key.ID, &key.TenantID); err != nil {
			rows.Close()
			return nil, err
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	for _, key := range keys {
		scoped := *c
		if c.cfg.MultiTenant {
			scoped.tenantID = key.TenantID
		}
		state, found, err := scoped.loadCatalogStateTx(ctx, tx, key.ID, false)
		if err != nil {
			return nil, err
		}
		if found {
			states = append(states, state)
		}
	}
	return states, nil
}

func (c *Coordinator) deleteLocalTablesTx(ctx context.Context, tx pgx.Tx, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	if c.cfg.MultiTenant {
		_, err := tx.Exec(ctx, `delete from public.iceberg_tables where id=any($1::uuid[])`, ids)
		return err
	}
	_, err := tx.Exec(ctx, `delete from storage.iceberg_tables where id=any($1::uuid[])`, ids)
	return err
}

func (c *Coordinator) upsertDiscoveredTableTx(ctx context.Context, tx pgx.Tx, table discoveredRemoteTable) error {
	metadata := table.State.Metadata
	if len(metadata) == 0 {
		metadata = json.RawMessage(`{}`)
	}
	if c.cfg.MultiTenant {
		_, err := tx.Exec(ctx, `
insert into public.iceberg_tables(
  tenant_id,catalog_id,bucket_name,namespace_id,name,location,remote_table_id,
  shard_key,shard_id,metadata_cache,metadata_location
)
values($1,$2,$3,$4,$5,$6,nullif($7,''),$8,
       (select id from public.shard where kind=$9 and shard_key=$8),$10,nullif($11,''))
on conflict(tenant_id,catalog_id,namespace_id,name) do update set
  location=excluded.location,remote_table_id=excluded.remote_table_id,
  shard_key=excluded.shard_key,shard_id=excluded.shard_id,
  metadata_cache=excluded.metadata_cache,metadata_location=excluded.metadata_location,
  updated_at=now()`, table.TenantID, table.CatalogID, table.CatalogName, table.NamespaceID,
			table.TableName, table.State.Location, table.State.RemoteTableID, table.ShardKey,
			icebergResourceKind, metadata, table.State.MetadataLocation)
		return err
	}
	_, err := tx.Exec(ctx, `
insert into storage.iceberg_tables(
  catalog_id,bucket_name,namespace_id,name,location,remote_table_id,
  shard_key,shard_id,coordination_shard_id,metadata_cache,metadata_location
)
values($1,$2,$3,$4,$5,nullif($6,''),$7,$7,
       (select id from public.shard where kind=$8 and shard_key=$7),$9,nullif($10,''))
on conflict(catalog_id,namespace_id,name) do update set
  location=excluded.location,remote_table_id=excluded.remote_table_id,
  shard_key=excluded.shard_key,shard_id=excluded.shard_id,
  coordination_shard_id=excluded.coordination_shard_id,
  metadata_cache=excluded.metadata_cache,metadata_location=excluded.metadata_location,
  updated_at=now()`, table.CatalogID, table.CatalogName, table.NamespaceID, table.TableName,
		table.State.Location, table.State.RemoteTableID, table.ShardKey, icebergResourceKind,
		metadata, table.State.MetadataLocation)
	return err
}

// CatalogTenants returns the control-plane tenants participating in the
// catalog-ID upgrade. The native upgrade starts from control metadata, not the
// complete tenant fleet.
func (c *Coordinator) CatalogTenants(ctx context.Context) ([]string, error) {
	if !c.cfg.MultiTenant {
		return nil, nil
	}
	result := []string{}
	err := c.control.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select distinct tenant_id from public.iceberg_catalogs order by tenant_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenantID string
			if err := rows.Scan(&tenantID); err != nil {
				return err
			}
			result = append(result, tenantID)
		}
		return rows.Err()
	})
	return result, err
}

// TenantCatalogIdentities reads the authoritative analytics-bucket UUIDs from
// one tenant database for the multitenant control-plane upgrade.
func (c *Coordinator) TenantCatalogIdentities(ctx context.Context) ([]CatalogIdentity, error) {
	if !c.cfg.MultiTenant {
		return nil, nil
	}
	if c.tenant == nil || c.effectiveTenantID() == "" {
		return nil, errors.New("tenant database and tenant ID are required for catalog ID sync")
	}
	result := []CatalogIdentity{}
	err := c.tenant.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select id::text,name from storage.buckets_analytics where deleted_at is null order by name`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			identity := CatalogIdentity{TenantID: c.effectiveTenantID()}
			if err := rows.Scan(&identity.ID, &identity.Name); err != nil {
				return err
			}
			result = append(result, identity)
		}
		return rows.Err()
	})
	return result, err
}

// SyncCatalogIDs performs the once-only catalog UUID backfill and rebuilds all
// Iceberg slot/reservation rows from the authoritative metastore tables.
func (c *Coordinator) SyncCatalogIDs(ctx context.Context, identities []CatalogIdentity) error {
	return c.control.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('event:upgrade-lock')::bigint)"); err != nil {
			return err
		}
		var upgradeCompleted bool
		if err := tx.QueryRow(ctx, `
select exists(select 1 from public.event_upgrades where event_id=$1)`, upgradeEventID).Scan(&upgradeCompleted); err != nil {
			return err
		}
		if !upgradeCompleted {
			if c.cfg.MultiTenant {
				sort.Slice(identities, func(i, j int) bool {
					if identities[i].TenantID == identities[j].TenantID {
						return identities[i].Name < identities[j].Name
					}
					return identities[i].TenantID < identities[j].TenantID
				})
				for _, identity := range identities {
					if _, err := uuid.Parse(identity.ID); err != nil || strings.TrimSpace(identity.TenantID) == "" || strings.TrimSpace(identity.Name) == "" {
						return fmt.Errorf("invalid analytics catalog identity for tenant %q", identity.TenantID)
					}
					tag, err := tx.Exec(ctx, `
update public.iceberg_catalogs set id=$1,updated_at=now()
where tenant_id=$2 and name=$3 and deleted_at is null`, identity.ID, identity.TenantID, identity.Name)
					if err != nil {
						return err
					}
					if tag.RowsAffected() == 0 {
						if _, err := tx.Exec(ctx, `
insert into public.iceberg_catalogs(id,tenant_id,name)
values($1,$2,$3)`, identity.ID, identity.TenantID, identity.Name); err != nil {
							return err
						}
					}
				}
			}
		}
		// The catalog-ID migration is once-only, but shard repair is deliberately
		// repeatable when shards are configured. Native installations without
		// Iceberg shards still run and record the database-only ID upgrade.
		if len(c.shards) > 0 {
			if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint)"); err != nil {
				return err
			}
			if err := c.ensureConfiguredShardsTx(ctx, tx); err != nil {
				return err
			}
			if err := c.rebuildShardAssignmentsTx(ctx, tx); err != nil {
				return err
			}
		}
		if upgradeCompleted {
			return nil
		}
		// Native Storage records only a successful, committed upgrade. The marker
		// is in the same transaction as both the ID backfill and shard repair, so a
		// failed attempt remains retryable and cannot be mistaken for completion.
		_, err := tx.Exec(ctx, `
insert into public.event_upgrades(event_id) values($1)
on conflict(event_id) do nothing`, upgradeEventID)
		return err
	})
}

func (c *Coordinator) backfillTableShardsTx(ctx context.Context, tx pgx.Tx) error {
	if err := c.ensureConfiguredShardsTx(ctx, tx); err != nil {
		return err
	}
	defaultShard := c.shards[0]
	if c.cfg.MultiTenant {
		if _, err := tx.Exec(ctx, `
insert into public.shard(kind,shard_key,capacity,status,next_slot)
select distinct $1,t.shard_key,10000,'active',0 from public.iceberg_tables t
where nullif(t.shard_key,'') is not null
on conflict(kind,shard_key) do nothing`, icebergResourceKind); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
update public.iceberg_tables t
set shard_key=coalesce(nullif(t.shard_key,''),$2),shard_id=s.id,updated_at=now()
from public.shard s
where s.kind=$1 and s.shard_key=coalesce(nullif(t.shard_key,''),$2)
  and (t.shard_id is distinct from s.id or t.shard_key is null or t.shard_key='')`, icebergResourceKind, defaultShard)
		return err
	}
	if _, err := tx.Exec(ctx, `
insert into public.shard(kind,shard_key,capacity,status,next_slot)
select distinct $1,t.shard_key,10000,'active',0 from storage.iceberg_tables t
where nullif(t.shard_key,'') is not null
on conflict(kind,shard_key) do nothing`, icebergResourceKind); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
update storage.iceberg_tables t
set shard_key=coalesce(nullif(t.shard_key,''),$2),
    shard_id=coalesce(nullif(t.shard_id,''),coalesce(nullif(t.shard_key,''),$2)),
    coordination_shard_id=s.id,updated_at=now()
from public.shard s
where s.kind=$1 and s.shard_key=coalesce(nullif(t.shard_key,''),$2)
  and (t.coordination_shard_id is distinct from s.id or t.shard_key is null or t.shard_key=''
       or t.shard_id is null or t.shard_id='')`, icebergResourceKind, defaultShard)
	return err
}

func (c *Coordinator) rebuildShardAssignmentsTx(ctx context.Context, tx pgx.Tx) error {
	// Treat confirmed reservations as the authority before deriving a fresh
	// assignment. This repairs the specific crash residue where a used slot was
	// left behind without any reservation, including duplicate resource slots.
	if err := cleanupOrphanIcebergSlotsTx(ctx, tx); err != nil {
		return err
	}
	if err := c.backfillTableShardsTx(ctx, tx); err != nil {
		return err
	}
	var overfullShard string
	var used, capacity int
	var err error
	if c.cfg.MultiTenant {
		err = tx.QueryRow(ctx, `
select s.shard_key,count(*)::int,s.capacity
from public.iceberg_tables t join public.shard s on s.id=t.shard_id
where s.kind=$1 group by s.id,s.shard_key,s.capacity
having count(*)>s.capacity limit 1`, icebergResourceKind).Scan(&overfullShard, &used, &capacity)
	} else {
		err = tx.QueryRow(ctx, `
select s.shard_key,count(*)::int,s.capacity
from storage.iceberg_tables t join public.shard s on s.id=t.coordination_shard_id
where s.kind=$1 group by s.id,s.shard_key,s.capacity
having count(*)>s.capacity limit 1`, icebergResourceKind).Scan(&overfullShard, &used, &capacity)
	}
	if err == nil {
		return fmt.Errorf("Iceberg shard %s capacity exceeded: %d > %d", overfullShard, used, capacity)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if _, err := tx.Exec(ctx, `delete from public.shard_reservation where kind=$1`, icebergResourceKind); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
delete from public.shard_slots sl using public.shard s
where sl.shard_id=s.id and s.kind=$1`, icebergResourceKind); err != nil {
		return err
	}

	if c.cfg.MultiTenant {
		if _, err := tx.Exec(ctx, `
with ranked as (
  select t.tenant_id,t.catalog_id,t.namespace_id,t.name,t.shard_id,
         (row_number() over(partition by t.shard_id order by t.id)-1)::int as slot_no,
         ($1||'::'||t.catalog_id::text||'::'||t.namespace_id::text||'/'||t.name) as resource_id
  from public.iceberg_tables t where t.shard_id is not null
)
insert into public.shard_slots(shard_id,slot_no,tenant_id,resource_id)
select shard_id,slot_no,tenant_id,resource_id from ranked`, icebergResourceKind); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
insert into public.shard_reservation(kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
select $1,sl.tenant_id,sl.resource_id,sl.shard_id,sl.slot_no,'confirmed',now()+interval '5 minutes'
from public.shard_slots sl join public.shard s on s.id=sl.shard_id where s.kind=$1`, icebergResourceKind); err != nil {
			return err
		}
	} else {
		tenantID := c.effectiveTenantID()
		if tenantID == "" {
			return errors.New("tenant ID is required to rebuild single-tenant Iceberg shards")
		}
		if _, err := tx.Exec(ctx, `
with ranked as (
  select t.catalog_id,t.namespace_id,t.name,t.coordination_shard_id as shard_id,
         (row_number() over(partition by t.coordination_shard_id order by t.id)-1)::int as slot_no,
         ($1||'::'||t.catalog_id::text||'::'||t.namespace_id::text||'/'||t.name) as resource_id
  from storage.iceberg_tables t where t.coordination_shard_id is not null
)
insert into public.shard_slots(shard_id,slot_no,tenant_id,resource_id)
select shard_id,slot_no,$2,resource_id from ranked`, icebergResourceKind, tenantID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
insert into public.shard_reservation(kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
select $1,sl.tenant_id,sl.resource_id,sl.shard_id,sl.slot_no,'confirmed',now()+interval '5 minutes'
from public.shard_slots sl join public.shard s on s.id=sl.shard_id where s.kind=$1`, icebergResourceKind); err != nil {
			return err
		}
	}
	// Repeat the reservation-authoritative cleanup after refill so future code
	// changes cannot commit an orphan or a second slot for the same resource.
	if err := cleanupOrphanIcebergSlotsTx(ctx, tx); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
create unique index if not exists shard_slots_tenant_resource_unique_idx
on public.shard_slots(coalesce(tenant_id,''),resource_id)
where resource_id is not null`); err != nil {
		return fmt.Errorf("enforce one Iceberg slot per resource: %w", err)
	}
	if err := validateIcebergShardAssignmentsTx(ctx, tx); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
update public.shard s set next_slot=coalesce((
  select max(sl.slot_no)+1 from public.shard_slots sl where sl.shard_id=s.id
),0) where s.kind=$1`, icebergResourceKind)
	return err
}

func cleanupOrphanIcebergSlotsTx(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `
update public.shard_slots sl
set tenant_id=null,resource_id=null
from public.shard s
where s.id=sl.shard_id and s.kind=$1 and sl.resource_id is not null
  and not exists (
    select 1 from public.shard_reservation r
    where r.kind=$1 and r.status='confirmed'
      and r.shard_id=sl.shard_id and r.slot_no=sl.slot_no
      and r.tenant_id is not distinct from sl.tenant_id
      and r.resource_id=sl.resource_id
  )`, icebergResourceKind); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
with ranked as (
  select sl.shard_id,sl.slot_no,
         row_number() over(
           partition by sl.tenant_id,sl.resource_id
           order by sl.shard_id,sl.slot_no
         ) as resource_rank
  from public.shard_slots sl
  join public.shard s on s.id=sl.shard_id
  where s.kind=$1 and sl.resource_id is not null
)
update public.shard_slots sl
set tenant_id=null,resource_id=null
from ranked r
where sl.shard_id=r.shard_id and sl.slot_no=r.slot_no and r.resource_rank>1`, icebergResourceKind); err != nil {
		return err
	}
	// If corrupt historical data contained more than one confirmed reservation
	// for a resource, the deterministic slot de-duplication above may leave one
	// reservation without a matching used slot. Remove that stale authority too.
	_, err := tx.Exec(ctx, `
delete from public.shard_reservation r
using public.shard s
where s.id=r.shard_id and s.kind=$1 and r.kind=$1 and r.status='confirmed'
  and not exists (
    select 1 from public.shard_slots sl
    where sl.shard_id=r.shard_id and sl.slot_no=r.slot_no
      and sl.tenant_id is not distinct from r.tenant_id
      and sl.resource_id=r.resource_id
  )`, icebergResourceKind)
	return err
}

func validateIcebergShardAssignmentsTx(ctx context.Context, tx pgx.Tx) error {
	var invalid bool
	if err := tx.QueryRow(ctx, `
select exists (
  select 1 from public.shard_slots sl
  join public.shard s on s.id=sl.shard_id
  where s.kind=$1 and sl.resource_id is not null
    and not exists (
      select 1 from public.shard_reservation r
      where r.kind=$1 and r.status='confirmed'
        and r.shard_id=sl.shard_id and r.slot_no=sl.slot_no
        and r.tenant_id is not distinct from sl.tenant_id
        and r.resource_id=sl.resource_id
    )
)`, icebergResourceKind).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("Iceberg shard rebuild left a used slot without a confirmed reservation")
	}
	if err := tx.QueryRow(ctx, `
select exists (
  select 1 from public.shard_slots sl
  join public.shard s on s.id=sl.shard_id
  where s.kind=$1 and sl.resource_id is not null
  group by sl.tenant_id,sl.resource_id
  having count(*)>1
)`, icebergResourceKind).Scan(&invalid); err != nil {
		return err
	}
	if invalid {
		return errors.New("Iceberg shard rebuild assigned one resource to multiple slots")
	}
	return nil
}

type remoteCoordinatorClient struct {
	client *RemoteClient
}

func (r *remoteCoordinatorClient) listNamespaces(ctx context.Context, warehouse string) ([]string, error) {
	result := []string{}
	pageToken := ""
	seen := map[string]struct{}{}
	for {
		body, err := r.client.listNamespaces(ctx, warehouse, pageToken)
		if err != nil {
			return nil, err
		}
		entries, err := requiredRemoteArray(body, "namespaces")
		if err != nil {
			return nil, fmt.Errorf("invalid Iceberg namespace list: %w", err)
		}
		for index, raw := range entries {
			parts, ok := raw.([]any)
			if !ok || len(parts) != 1 {
				return nil, fmt.Errorf("invalid Iceberg namespace identifier at index %d", index)
			}
			name, ok := parts[0].(string)
			if !ok || strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("invalid Iceberg namespace name at index %d", index)
			}
			result = append(result, name)
		}
		next, err := optionalRemoteString(body, "next-page-token")
		if err != nil {
			return nil, err
		}
		if next == "" {
			break
		}
		if _, duplicate := seen[next]; duplicate {
			return nil, errors.New("Iceberg catalog repeated a namespace page token")
		}
		seen[next] = struct{}{}
		pageToken = next
	}
	return result, nil
}

func (r *remoteCoordinatorClient) listTables(ctx context.Context, warehouse, namespace string) ([]string, error) {
	result := []string{}
	pageToken := ""
	seen := map[string]struct{}{}
	for {
		body, err := r.client.listTablesPage(ctx, warehouse, namespace, pageToken, 1000)
		if err != nil {
			return nil, err
		}
		entries, err := requiredRemoteArray(body, "identifiers")
		if err != nil {
			return nil, fmt.Errorf("invalid Iceberg table list: %w", err)
		}
		for index, raw := range entries {
			entry, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("invalid Iceberg table identifier at index %d", index)
			}
			parts, ok := entry["namespace"].([]any)
			if !ok || len(parts) != 1 || parts[0] != namespace {
				return nil, fmt.Errorf("invalid Iceberg table namespace at index %d", index)
			}
			name, ok := entry["name"].(string)
			if !ok || strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("invalid Iceberg table name at index %d", index)
			}
			result = append(result, name)
		}
		next, err := optionalRemoteString(body, "next-page-token")
		if err != nil {
			return nil, err
		}
		if next == "" {
			break
		}
		if _, duplicate := seen[next]; duplicate {
			return nil, errors.New("Iceberg catalog repeated a table page token")
		}
		seen[next] = struct{}{}
		pageToken = next
	}
	return result, nil
}

func (r *remoteCoordinatorClient) loadTable(ctx context.Context, warehouse, namespace, table string) (remoteTableState, error) {
	body, err := r.client.loadTable(ctx, warehouse, namespace, table)
	if err != nil {
		return remoteTableState{}, err
	}
	state := remoteTableState{Name: table}
	var ok bool
	if state.MetadataLocation, err = optionalRemoteString(body, "metadata-location"); err != nil {
		return remoteTableState{}, err
	}
	metadata, ok := body["metadata"].(map[string]any)
	if !ok {
		return remoteTableState{}, fmt.Errorf("remote Iceberg table %s has invalid metadata", table)
	}
	state.Metadata = marshalMetadata(metadata)
	state.Location, ok = metadata["location"].(string)
	if !ok || strings.TrimSpace(state.Location) == "" {
		return remoteTableState{}, fmt.Errorf("remote Iceberg table %s has no data location", table)
	}
	if rawID, exists := metadata["table-uuid"]; exists && rawID != nil {
		state.RemoteTableID, ok = rawID.(string)
		if !ok {
			return remoteTableState{}, fmt.Errorf("remote Iceberg table %s has invalid table UUID", table)
		}
	}
	return state, nil
}

func (r *remoteCoordinatorClient) dropTable(ctx context.Context, warehouse, namespace, table string) error {
	return r.client.dropTable(ctx, warehouse, namespace, table, true)
}

func (r *remoteCoordinatorClient) dropNamespace(ctx context.Context, warehouse, namespace string) error {
	return r.client.dropNamespace(ctx, warehouse, namespace)
}

func requiredRemoteArray(body map[string]any, field string) ([]any, error) {
	value, exists := body[field]
	if !exists {
		return nil, fmt.Errorf("missing %s", field)
	}
	values, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%s must be an array", field)
	}
	return values, nil
}

func optionalRemoteString(body map[string]any, field string) (string, error) {
	value, exists := body[field]
	if !exists || value == nil {
		return "", nil
	}
	result, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("invalid Iceberg response: %s must be a string", field)
	}
	return result, nil
}

func isRemoteNotFound(err error) bool {
	return remoteStatus(err) == http.StatusNotFound
}

func marshalMetadata(value any) json.RawMessage {
	data, _ := json.Marshal(value)
	return data
}
