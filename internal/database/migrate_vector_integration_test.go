package database

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestNativeVectorMetadataMigrationBackfillsAndDropsLegacyShapeIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
do $roles$
begin
  if not exists(select 1 from pg_roles where rolname='anon') then create role anon nologin noinherit; end if;
  if not exists(select 1 from pg_roles where rolname='authenticated') then create role authenticated nologin noinherit; end if;
  if not exists(select 1 from pg_roles where rolname='service_role') then create role service_role nologin noinherit bypassrls; end if;
end
$roles$;
create extension if not exists pgcrypto;
create schema storage;
create type storage.buckettype as enum ('STANDARD','ANALYTICS');
create table storage.vector_buckets (
  name text primary key,
  created_at timestamptz not null default now()
);
create table storage.vector_indexes (
  bucket_name text not null references storage.vector_buckets(name) on delete cascade,
  name text not null,
  data_type text not null,
  dimension integer not null,
  distance_metric text not null,
  non_filterable_metadata_keys text[] not null default '{}',
  created_at timestamptz not null default now(),
  primary key(bucket_name,name)
);
create table storage.vectors (
  bucket_name text not null,
  index_name text not null,
  key text not null,
  data jsonb not null,
  metadata jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key(bucket_name,index_name,key),
  foreign key(bucket_name,index_name) references storage.vector_indexes(bucket_name,name) on delete cascade
);
insert into storage.vector_buckets(name) values('legacy-bucket');
insert into storage.vector_indexes(bucket_name,name,data_type,dimension,distance_metric,non_filterable_metadata_keys)
values('legacy-bucket','legacy-index','float32',3,'cosine',array['private','internal']);
insert into storage.vectors(bucket_name,index_name,key,data,metadata)
values('legacy-bucket','legacy-index','key-1','[1,2,3]'::jsonb,'{}'::jsonb)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.ensureNativeVectorMetadataSchema(t.Context()); err != nil {
		t.Fatalf("migrate native Vector metadata: %v", err)
	}
	if err := db.ensureNativeVectorMetadataSchema(t.Context()); err != nil {
		t.Fatalf("re-run native Vector metadata migration: %v", err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var labels, bucketType, bucketID, metadata string
		var legacyTable, rls bool
		var columns []string
		if err := tx.QueryRow(t.Context(), `
select
  (select string_agg(e.enumlabel,',' order by e.enumsortorder)
   from pg_enum e where e.enumtypid='storage.buckettype'::regtype),
  (select type::text from storage.buckets_vectors where id='legacy-bucket'),
  (select bucket_id from storage.vector_indexes where name='legacy-index'),
  (select metadata_configuration::text from storage.vector_indexes where name='legacy-index'),
  to_regclass('storage.vector_buckets') is not null,
  (select relrowsecurity from pg_class where oid='storage.vector_indexes'::regclass),
  (select array_agg(attname::text order by attname)
   from pg_attribute where attrelid='storage.vector_indexes'::regclass and attnum>0 and not attisdropped)
`).Scan(&labels, &bucketType, &bucketID, &metadata, &legacyTable, &rls, &columns); err != nil {
			return err
		}
		if labels != "STANDARD,ANALYTICS,VECTOR" || bucketType != "VECTOR" || bucketID != "legacy-bucket" ||
			metadata != `{"nonFilterableMetadataKeys": ["private", "internal"]}` || legacyTable || !rls {
			t.Fatalf("migrated Vector metadata labels/type/bucket/config/legacy/rls = %q/%q/%q/%q/%v/%v",
				labels, bucketType, bucketID, metadata, legacyTable, rls)
		}
		wantColumns := []string{"bucket_id", "created_at", "data_type", "dimension", "distance_metric", "id", "metadata_configuration", "name", "updated_at"}
		if len(columns) != len(wantColumns) {
			t.Fatalf("vector_indexes columns = %v, want %v", columns, wantColumns)
		}
		for index := range columns {
			if columns[index] != wantColumns[index] {
				t.Fatalf("vector_indexes columns = %v, want %v", columns, wantColumns)
			}
		}
		var sagaColumns []string
		var sagaRLS, sagaOwner, sagaPrivate bool
		var sagaPK string
		if err := tx.QueryRow(t.Context(), `
select
  (select array_agg(attname::text order by attname)
   from pg_attribute where attrelid='storage.vector_index_deletions'::regclass
     and attnum>0 and not attisdropped),
  c.relrowsecurity,
  c.relowner=d.datdba,
  not exists (
    select 1 from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
    where acl.grantee<>c.relowner
  ),
  (select pg_get_constraintdef(oid,true) from pg_constraint
   where conrelid=c.oid and conname='vector_index_deletions_pkey')
from pg_class c
join pg_namespace n on n.oid=c.relnamespace
cross join pg_database d
where n.nspname='storage' and c.relname='vector_index_deletions'
  and d.datname=current_database()`).Scan(&sagaColumns, &sagaRLS, &sagaOwner, &sagaPrivate, &sagaPK); err != nil {
			return err
		}
		wantSagaColumns := []string{"bucket_id", "created_at", "index_id", "index_name", "physical_database_id", "physical_database_name", "physical_relation_oid", "physical_table_name", "tenant_id", "updated_at"}
		if fmt.Sprint(sagaColumns) != fmt.Sprint(wantSagaColumns) || !sagaRLS || !sagaOwner || !sagaPrivate || sagaPK != "PRIMARY KEY (tenant_id, bucket_id, index_name)" {
			t.Fatalf("vector deletion saga columns/RLS/owner/private/PK = %v/%t/%t/%t/%q",
				sagaColumns, sagaRLS, sagaOwner, sagaPrivate, sagaPK)
		}
		var bindingColumns []string
		var bindingRLS, bindingOwner, bindingPrivate bool
		var bindingPK string
		if err := tx.QueryRow(t.Context(), `
select
  (select array_agg(attname::text order by attname)
   from pg_attribute where attrelid='storage.vector_physical_database_bindings'::regclass
     and attnum>0 and not attisdropped),
  c.relrowsecurity,
  c.relowner=d.datdba,
  not exists (
    select 1 from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
    where acl.grantee<>c.relowner
  ),
  (select pg_get_constraintdef(oid,true) from pg_constraint
   where conrelid=c.oid and conname='vector_physical_database_bindings_pkey')
from pg_class c
join pg_namespace n on n.oid=c.relnamespace
cross join pg_database d
where n.nspname='storage' and c.relname='vector_physical_database_bindings'
  and d.datname=current_database()`).Scan(&bindingColumns, &bindingRLS, &bindingOwner, &bindingPrivate, &bindingPK); err != nil {
			return err
		}
		wantBindingColumns := []string{"created_at", "physical_database_id", "physical_database_name", "tenant_id", "updated_at"}
		if fmt.Sprint(bindingColumns) != fmt.Sprint(wantBindingColumns) || !bindingRLS || !bindingOwner || !bindingPrivate || bindingPK != "PRIMARY KEY (tenant_id)" {
			t.Fatalf("vector physical binding columns/RLS/owner/private/PK = %v/%t/%t/%t/%q",
				bindingColumns, bindingRLS, bindingOwner, bindingPrivate, bindingPK)
		}
		var vectorRows int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.vectors where bucket_name='legacy-bucket' and index_name='legacy-index'`).Scan(&vectorRows); err != nil {
			return err
		}
		if vectorRows != 1 {
			t.Fatalf("preserved internal vector rows = %d, want 1", vectorRows)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBootstrapV10AddsDurableVectorDeletionSagaIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
drop table storage.vector_index_deletions;
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v10',status='COMPLETED',updated_at=now()
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values(
  'go-storage','sha256:vector-saga-v10-source','go-storage-bootstrap-v9',
  'go-storage-bootstrap-v10','COMPLETED',now(),now()
);
update pgboss_v10.go_storage_queue_identity
set version='go-storage-bootstrap-v10' where singleton=true`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() v10 -> v11: %v", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	var tableExists, rls, private, owner bool
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
  to_regclass('storage.vector_index_deletions') is not null,
  c.relrowsecurity,
  not exists(
    select 1 from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
    where acl.grantee<>c.relowner
  ),
  c.relowner=d.datdba
from pg_class c cross join pg_database d
where c.oid='storage.vector_index_deletions'::regclass
  and d.datname=current_database()`).Scan(&tableExists, &rls, &private, &owner)
	}); err != nil {
		t.Fatal(err)
	}
	if !tableExists || !rls || !private || !owner {
		t.Fatalf("v11 saga table exists/RLS/private/owner = %t/%t/%t/%t", tableExists, rls, private, owner)
	}
}
