package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ensureNativeVectorMetadataSchema upgrades the early Go-only Vector metadata
// layout to Storage's native tenant schema. This is deliberately a
// migration-first boundary: the old vector metadata relation cannot be served
// concurrently by old and new binaries because native uses a different key.
func (p *Pool) ensureNativeVectorMetadataSchema(ctx context.Context) error {
	// PostgreSQL does not permit a newly-added enum value to be used until the
	// transaction that added it commits. Keep this tiny catalog change in its
	// own transaction before creating/backfilling VECTOR rows.
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
do $enum$
begin
  if not exists (
    select 1 from pg_enum e
    where e.enumtypid=to_regtype('storage.buckettype') and e.enumlabel='VECTOR'
  ) then
    alter type storage.buckettype add value 'VECTOR';
  end if;
end
$enum$`)
		return err
	}); err != nil {
		return fmt.Errorf("upgrade native Vector bucket type: %w", err)
	}

	if err := p.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
create table if not exists storage.buckets_vectors (
  id text primary key,
  type storage.buckettype not null default 'VECTOR',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

alter table storage.vector_indexes add column if not exists id text;
alter table storage.vector_indexes add column if not exists bucket_id text;
alter table storage.vector_indexes add column if not exists metadata_configuration jsonb;
alter table storage.vector_indexes add column if not exists updated_at timestamptz;

do $legacy_buckets$
begin
  if to_regclass('storage.vector_buckets') is not null then
    insert into storage.buckets_vectors(id,created_at,updated_at)
    select name,created_at,created_at from storage.vector_buckets
    on conflict(id) do nothing;
  end if;
end
$legacy_buckets$;

update storage.vector_indexes
set id=coalesce(id,gen_random_uuid()::text),
    updated_at=coalesce(updated_at,created_at,now());
do $legacy$
begin
  if exists(select 1 from information_schema.columns
    where table_schema='storage' and table_name='vector_indexes' and column_name='bucket_name') then
    update storage.vector_indexes set bucket_id=coalesce(bucket_id,bucket_name);
  end if;
  if exists(select 1 from information_schema.columns
    where table_schema='storage' and table_name='vector_indexes' and column_name='non_filterable_metadata_keys') then
    update storage.vector_indexes
    set metadata_configuration=case
      when metadata_configuration is not null then metadata_configuration
      when cardinality(non_filterable_metadata_keys)>0 then
        jsonb_build_object('nonFilterableMetadataKeys',to_jsonb(non_filterable_metadata_keys))
      else null
    end;
  end if;
end
$legacy$;

insert into storage.buckets_vectors(id)
select distinct bucket_id from storage.vector_indexes
where bucket_id is not null
on conflict(id) do nothing;

alter table storage.vectors drop constraint if exists vectors_bucket_name_index_name_fkey;
alter table storage.vector_indexes drop constraint if exists vector_indexes_bucket_name_fkey;
alter table storage.vector_indexes drop constraint if exists vector_indexes_bucket_id_fkey;
alter table storage.vector_indexes drop constraint if exists vector_indexes_pkey;

alter table storage.vector_indexes alter column id set default gen_random_uuid();
alter table storage.vector_indexes alter column id set not null;
alter table storage.vector_indexes alter column bucket_id set not null;
alter table storage.vector_indexes alter column updated_at set default now();
alter table storage.vector_indexes alter column updated_at set not null;
alter table storage.vector_indexes alter column name type text collate "C";

alter table storage.vector_indexes drop column if exists bucket_name;
alter table storage.vector_indexes drop column if exists non_filterable_metadata_keys;
drop table if exists storage.vector_buckets;

alter table storage.vector_indexes
  add constraint vector_indexes_pkey primary key(id);
alter table storage.vector_indexes
  add constraint vector_indexes_bucket_id_fkey foreign key(bucket_id)
  references storage.buckets_vectors(id) on delete no action;
create unique index if not exists vector_indexes_name_bucket_id_idx
  on storage.vector_indexes(name,bucket_id);
alter table storage.vectors
  add constraint vectors_bucket_name_index_name_fkey foreign key(bucket_name,index_name)
  references storage.vector_indexes(bucket_id,name) on delete cascade;

-- Cross-database pgvector deletion cannot be made atomic with the native
-- metadata row. Persist the exact logical and physical generations before a
-- DROP so startup and request paths can safely finish an interrupted delete.
-- This is a Go runtime-private extension; the two native metadata relations
-- above intentionally retain their exact upstream column sets.
create table if not exists storage.vector_physical_database_bindings (
  tenant_id text collate "C" primary key,
  physical_database_id uuid not null,
  physical_database_name text collate "C" not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create table if not exists storage.vector_index_deletions (
  tenant_id text collate "C" not null,
  bucket_id text collate "C" not null,
  index_name text collate "C" not null,
  index_id text not null,
  physical_table_name text collate "C" not null,
  physical_database_id uuid not null,
  physical_database_name text collate "C" not null,
  physical_relation_oid bigint,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key(tenant_id,bucket_id,index_name),
  check(physical_relation_oid is null or physical_relation_oid>0)
);

-- v11 was never published, so an earlier development build may have created
-- the deletion relation without the physical database generation. It is not
-- safe to invent that value for an in-flight deletion: the metadata database
-- cannot prove which external pgvector database originally supplied the OID.
alter table storage.vector_index_deletions
  add column if not exists physical_database_id uuid;
alter table storage.vector_index_deletions
  add column if not exists physical_database_name text collate "C";
do $vector_delete_identity$
begin
  if exists(select 1 from storage.vector_index_deletions
    where physical_database_id is null or physical_database_name is null) then
    raise exception 'legacy pgvector deletion intents have no physical database identity; reconcile them with the creating binary before v11';
  end if;
end
$vector_delete_identity$;
alter table storage.vector_index_deletions
  alter column physical_database_id set not null,
  alter column physical_database_name set not null;

alter table storage.buckets_vectors enable row level security;
alter table storage.vector_indexes enable row level security;
alter table storage.vector_physical_database_bindings enable row level security;
alter table storage.vector_index_deletions enable row level security;
revoke all on storage.buckets_vectors, storage.vector_indexes from public, anon, authenticated, service_role;
grant select on storage.buckets_vectors, storage.vector_indexes to anon, authenticated, service_role;
revoke all on storage.vector_physical_database_bindings from public, anon, authenticated, service_role;
revoke all on storage.vector_index_deletions from public, anon, authenticated, service_role;
`)
		return err
	}); err != nil {
		return fmt.Errorf("upgrade native Vector metadata schema: %w", err)
	}
	return nil
}
