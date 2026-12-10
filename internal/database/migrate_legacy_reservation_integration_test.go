package database

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestBootstrapLegacyIcebergReservationReplayPreservesNativeAssignmentIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("initial Bootstrap() = %v", err)
	}

	catalogID := uuid.MustParse("00000000-0000-4000-8000-000000000301")
	namespaceID := uuid.MustParse("00000000-0000-4000-8000-000000000302")
	resourceID := fmt.Sprintf("iceberg-table::%s::%s/table-a", catalogID, namespaceID)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
create table storage.iceberg_shards (
  shard_key text primary key,
  capacity integer not null,
  next_slot integer not null
);
create table storage.iceberg_reservations (
  shard_key text not null,
  slot_no integer not null,
  catalog_name text not null,
  namespace_name text not null,
  table_name text not null,
  primary key(shard_key,slot_no)
);`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.buckets_analytics(id,name) values($1,'catalog-a')`, catalogID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.iceberg_namespaces(id,catalog_id,bucket_name,name)
values($2,$1,'catalog-a','namespace-a')`, catalogID, namespaceID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.iceberg_shards(shard_key,capacity,next_slot)
values('legacy-shard',100,1);
insert into storage.iceberg_reservations(
  shard_key,slot_no,catalog_name,namespace_name,table_name
) values('legacy-shard',0,'catalog-a','namespace-a','table-a')`)
		return err
	}); err != nil {
		t.Fatalf("create legacy reservation fixture: %v", err)
	}

	if err := db.RepairBootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() importing legacy reservation = %v", err)
	}
	assertIcebergResourceAssignment(t, db, resourceID, "legacy-shard", 0)

	// Simulate the native coordinator moving the resource. The legacy audit
	// tables deliberately retain their original shard and must not win a replay.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
create unique index shard_slots_tenant_resource_unique_idx
on public.shard_slots(coalesce(tenant_id,''),resource_id)
where resource_id is not null`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
delete from public.shard_reservation
where tenant_id='default' and kind='iceberg-table' and resource_id=$1`, resourceID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
update public.shard_slots set tenant_id=null,resource_id=null
where tenant_id='default' and resource_id=$1`, resourceID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.shard(kind,shard_key,capacity,next_slot,status)
values('iceberg-table','native-shard',100,8,'active')`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.shard_slots(shard_id,slot_no,tenant_id,resource_id)
select id,7,'default',$1 from public.shard
			where kind='iceberg-table' and shard_key='native-shard'`, resourceID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into public.shard_reservation(
  kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at
)
select 'iceberg-table','default',$1,id,7,'confirmed',now()+interval '100 years'
from public.shard where kind='iceberg-table' and shard_key='native-shard'`, resourceID)
		return err
	}); err != nil {
		t.Fatalf("move resource to native shard: %v", err)
	}

	if err := db.RepairBootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() replay after native shard move = %v", err)
	}
	assertIcebergResourceAssignment(t, db, resourceID, "native-shard", 7)

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var oldSlotResource *string
		if err := tx.QueryRow(t.Context(), `
select sl.resource_id
from public.shard_slots sl join public.shard s on s.id=sl.shard_id
where s.kind='iceberg-table' and s.shard_key='legacy-shard' and sl.slot_no=0`).Scan(&oldSlotResource); err != nil {
			return err
		}
		if oldSlotResource != nil {
			t.Fatalf("legacy slot was repopulated with %q", *oldSlotResource)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertIcebergResourceAssignment(t *testing.T, db *Pool, resourceID, wantShard string, wantSlot int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var count, reservationCount, slotNo int
		var shardKey string
		if err := tx.QueryRow(t.Context(), `
select count(*)::int,min(s.shard_key),min(sl.slot_no)
from public.shard_slots sl join public.shard s on s.id=sl.shard_id
where sl.tenant_id='default' and sl.resource_id=$1`, resourceID).Scan(&count, &shardKey, &slotNo); err != nil {
			return err
		}
		if count != 1 || shardKey != wantShard || slotNo != wantSlot {
			t.Fatalf("slot assignment = count:%d shard:%q slot:%d, want 1/%q/%d", count, shardKey, slotNo, wantShard, wantSlot)
		}
		if err := tx.QueryRow(t.Context(), `
select count(*)::int
from public.shard_reservation r join public.shard s on s.id=r.shard_id
where r.tenant_id='default' and r.kind='iceberg-table' and r.resource_id=$1
  and r.status='confirmed' and s.shard_key=$2 and r.slot_no=$3`, resourceID, wantShard, wantSlot).Scan(&reservationCount); err != nil {
			return err
		}
		if reservationCount != 1 {
			t.Fatalf("confirmed reservation count on %s/%d = %d, want 1", wantShard, wantSlot, reservationCount)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
