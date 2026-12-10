package iceberg

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test is opt-in because it owns and migrates the database in
// GO_STORAGE_TEST_DATABASE_URL. Use a disposable database, never a shared
// development database.
func TestCoordinatorShardLifecycleIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	catalogID, namespaceID := uuid.NewString(), uuid.NewString()
	catalogName := "integration-catalog-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			prefix := icebergResourceKind + "::" + catalogID + "::%"
			_, _ = tx.Exec(cleanupCtx, `delete from public.shard_reservation where resource_id like $1`, prefix)
			_, _ = tx.Exec(cleanupCtx, `update public.shard_slots set tenant_id=null,resource_id=null where resource_id like $1`, prefix)
			_, _ = tx.Exec(cleanupCtx, `delete from storage.iceberg_tables where catalog_id=$1`, catalogID)
			_, _ = tx.Exec(cleanupCtx, `delete from storage.iceberg_namespaces where catalog_id=$1`, catalogID)
			_, err := tx.Exec(cleanupCtx, `delete from storage.buckets_analytics where id=$1`, catalogID)
			return err
		})
	})
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets_analytics(id,name) values($1,$2)`, catalogID, catalogName); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.iceberg_namespaces(id,catalog_id,bucket_name,name)
values($1,$2,$3,'integration_namespace')`, namespaceID, catalogID, catalogName)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	coordinator := &Coordinator{
		control:  db,
		cfg:      config.Config{TenantID: "default"},
		tenantID: "default",
		shards:   []string{"warehouse-a"},
	}
	resource := TableResource{CatalogID: catalogID, NamespaceID: namespaceID, TableName: "table_a"}
	reservation, err := coordinator.ReserveTable(t.Context(), resource)
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := coordinator.ReserveTable(t.Context(), resource)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate.ID != reservation.ID || duplicate.SlotNo != reservation.SlotNo {
		t.Fatalf("duplicate reservation = %#v, want %#v", duplicate, reservation)
	}
	if err := coordinator.ConfirmReservation(t.Context(), reservation.ID, resource); err != nil {
		t.Fatal(err)
	}

	tableID := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.iceberg_tables(
  id,catalog_id,bucket_name,namespace_id,name,location,shard_key,shard_id,coordination_shard_id
) values($1,$2,$3,$4,'table_a','s3://warehouse/table-a',$5,$5,$6)`,
			tableID, catalogID, catalogName, namespaceID, reservation.ShardKey, reservation.ShardID)
		if err != nil {
			return err
		}
		return coordinator.rebuildShardAssignmentsTx(t.Context(), tx)
	}); err != nil {
		t.Fatal(err)
	}

	// Reproduce a historical crash residue: the same resource occupies another
	// used slot but only the canonical slot has a confirmed reservation. Also
	// pre-complete the once-only ID upgrade, which previously made SyncCatalogIDs
	// return before repairing shard state.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		resourceID := resource.resourceID()
		// Simulate a database created before the coordinator installed its unique
		// used-resource invariant.
		if _, err := tx.Exec(t.Context(), `drop index if exists public.shard_slots_tenant_resource_unique_idx`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.shard_slots(shard_id,slot_no,tenant_id,resource_id)
values($1,2,'default',$2)`, reservation.ShardID, resourceID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `update public.shard set next_slot=greatest(next_slot,3) where id=$1`, reservation.ShardID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into public.event_upgrades(event_id) values($1)
on conflict(event_id) do nothing`, upgradeEventID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.SyncCatalogIDs(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var usedSlots, orphanSlots int
		if err := tx.QueryRow(t.Context(), `
select count(*) filter(where sl.resource_id=$2),
       count(*) filter(where sl.resource_id is not null and r.id is null)
from public.shard_slots sl
join public.shard s on s.id=sl.shard_id and s.kind=$1
left join public.shard_reservation r
  on r.shard_id=sl.shard_id and r.slot_no=sl.slot_no and r.status='confirmed'
where sl.shard_id=$3`, icebergResourceKind, resource.resourceID(), reservation.ShardID).
			Scan(&usedSlots, &orphanSlots); err != nil {
			return err
		}
		if usedSlots != 1 || orphanSlots != 0 {
			t.Fatalf("repaired shard state = resource slots:%d orphan slots:%d", usedSlots, orphanSlots)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Removing the marker makes the once-only branch eligible again. A
	// successful run must insert the native event_id marker exactly once, while
	// subsequent runs remain safe and continue to repair shard state.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from public.event_upgrades where event_id=$1`, upgradeEventID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.SyncCatalogIDs(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.SyncCatalogIDs(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var markers int
		if err := tx.QueryRow(t.Context(), `select count(*) from public.event_upgrades where event_id=$1`, upgradeEventID).Scan(&markers); err != nil {
			return err
		}
		if markers != 1 {
			t.Fatalf("upgrade marker count = %d, want 1", markers)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var remoteShardID string
		var coordinationShardID int64
		if err := tx.QueryRow(t.Context(), `select shard_id,coordination_shard_id from storage.iceberg_tables where id=$1`, tableID).
			Scan(&remoteShardID, &coordinationShardID); err != nil {
			return err
		}
		if remoteShardID != "warehouse-a" || coordinationShardID != reservation.ShardID {
			t.Fatalf("table shards = (%q,%d), want (warehouse-a,%d)", remoteShardID, coordinationShardID, reservation.ShardID)
		}
		var used, reservations, nextSlot int
		if err := tx.QueryRow(t.Context(), `
select count(*) filter(where sl.resource_id is not null),
       (select count(*) from public.shard_reservation where kind=$1),s.next_slot
from public.shard s left join public.shard_slots sl on sl.shard_id=s.id
where s.id=$2 group by s.id`, icebergResourceKind, reservation.ShardID).Scan(&used, &reservations, &nextSlot); err != nil {
			return err
		}
		if used != 1 || reservations != 1 || nextSlot != 1 {
			t.Fatalf("rebuilt shard state = used:%d reservations:%d next:%d", used, reservations, nextSlot)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from storage.iceberg_tables where id=$1`, tableID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.FreeTable(t.Context(), reservation.ShardID, resource); err != nil {
		t.Fatal(err)
	}

	second := TableResource{CatalogID: catalogID, NamespaceID: namespaceID, TableName: "table_b"}
	secondReservation, err := coordinator.ReserveTable(t.Context(), second)
	if err != nil {
		t.Fatal(err)
	}
	if secondReservation.ShardID != reservation.ShardID || secondReservation.SlotNo != reservation.SlotNo {
		t.Fatalf("reused reservation = %#v, want shard %d slot %d", secondReservation, reservation.ShardID, reservation.SlotNo)
	}
	if err := coordinator.CancelReservation(t.Context(), secondReservation.ID); err != nil {
		t.Fatal(err)
	}
}

type reconciliationRaceRemote struct {
	warehouse  string
	namespace  string
	table      string
	loadCount  int
	secondLoad chan struct{}
	resume     chan struct{}
}

func (r *reconciliationRaceRemote) listNamespaces(_ context.Context, warehouse string) ([]string, error) {
	if warehouse != r.warehouse {
		return []string{}, nil
	}
	return []string{r.namespace}, nil
}

func (r *reconciliationRaceRemote) listTables(_ context.Context, warehouse, namespace string) ([]string, error) {
	if warehouse == r.warehouse && namespace == r.namespace {
		return []string{r.table}, nil
	}
	return []string{}, nil
}

func (r *reconciliationRaceRemote) loadTable(_ context.Context, warehouse, namespace, table string) (remoteTableState, error) {
	if warehouse != r.warehouse || namespace != r.namespace || table != r.table {
		return remoteTableState{}, errors.New("unexpected remote table")
	}
	r.loadCount++
	if r.loadCount == 2 {
		close(r.secondLoad)
		<-r.resume
	}
	return remoteTableState{
		Name:          table,
		Location:      "s3://race/table",
		RemoteTableID: uuid.NewString(),
		Metadata:      []byte(`{"location":"s3://race/table"}`),
	}, nil
}

func (r *reconciliationRaceRemote) dropTable(context.Context, string, string, string) error {
	return errors.New("not used")
}

func (r *reconciliationRaceRemote) dropNamespace(context.Context, string, string) error {
	return errors.New("not used")
}

func TestReconcileDoesNotResurrectConcurrentLocalDelete(t *testing.T) {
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

	catalogID, namespaceID, tableID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	warehouse := "race-warehouse-" + catalogID
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets_analytics(id,name) values($1,$2)`, catalogID, "race-catalog-"+catalogID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.iceberg_namespaces(id,catalog_id,bucket_name,name)
values($1,$2,$3,'race_namespace')`, namespaceID, catalogID, "race-catalog-"+catalogID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	coordinator := &Coordinator{
		control:  db,
		cfg:      config.Config{TenantID: "default"},
		tenantID: "default",
		shards:   []string{warehouse},
	}
	resource := TableResource{CatalogID: catalogID, NamespaceID: namespaceID, TableName: "race_table"}
	reservation, err := coordinator.ReserveTable(t.Context(), resource)
	if err != nil {
		t.Fatal(err)
	}
	if err := coordinator.ConfirmReservation(t.Context(), reservation.ID, resource); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.iceberg_tables(
  id,catalog_id,bucket_name,namespace_id,name,location,shard_key,shard_id,coordination_shard_id,metadata_cache
) values($1,$2,$3,$4,'race_table','s3://race/table',$5,$5,$6,'{"location":"s3://race/table"}')`,
			tableID, catalogID, "race-catalog-"+catalogID, namespaceID, warehouse, reservation.ShardID)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	remote := &reconciliationRaceRemote{
		warehouse:  warehouse,
		namespace:  RemoteNamespaceName("default", namespaceID),
		table:      "race_table",
		secondLoad: make(chan struct{}),
		resume:     make(chan struct{}),
	}
	coordinator.remote = remote
	errCh := make(chan error, 1)
	go func() { errCh <- coordinator.Reconcile(t.Context()) }()
	select {
	case <-remote.secondLoad:
	case err := <-errCh:
		t.Fatalf("reconcile ended before refresh barrier: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("reconcile did not reach refresh barrier")
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from storage.iceberg_tables where id=$1`, tableID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.FreeTable(t.Context(), reservation.ShardID, resource); err != nil {
		t.Fatal(err)
	}
	close(remote.resume)
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "metadata changed") {
			t.Fatalf("reconcile error = %v, want stale-snapshot retry", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reconcile did not finish")
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var tables, slots int
		if err := tx.QueryRow(t.Context(), `select count(*) from storage.iceberg_tables where id=$1`, tableID).Scan(&tables); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_slots where resource_id=$1`, resource.resourceID()).Scan(&slots); err != nil {
			return err
		}
		if tables != 0 || slots != 0 {
			t.Fatalf("stale reconciliation resurrected state: tables=%d slots=%d", tables, slots)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
