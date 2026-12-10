package database

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// CurrentBootstrapVersion is the control-plane marker for the complete schema
// emitted by Bootstrap. Keep every scheduler and status endpoint bound to this
// single value so a new DDL generation cannot be mistaken for an older one.
const (
	CurrentBootstrapVersion  = "go-storage-bootstrap-v11"
	previousBootstrapVersion = "go-storage-bootstrap-v10"
)

// Bootstrap creates and repairs the schema supported by this Go runtime. It is
// a Go-owned compatibility migration, not a replay of every upstream Storage
// migration. Production use therefore requires a fresh/dedicated database or
// an explicitly supported upgrade of an already Go-owned schema. Native
// Storage databases are inspect/export inputs only and are never converted in
// place. This bootstrap intentionally contains no application ACL policy;
// users retain the Supabase contract of defining policies on storage.objects.
func (p *Pool) Bootstrap(ctx context.Context) error {
	return p.bootstrap(ctx, false, BootstrapPolicy{})
}

// RepairBootstrap forces an idempotent schema repair even when the current
// readiness marker is present. Normal replicas must use Bootstrap so a process
// that finishes first cannot race redundant DDL against traffic from that same
// rollout. This entry point is for an explicitly isolated migration/repair job.
func (p *Pool) RepairBootstrap(ctx context.Context) error {
	return p.bootstrap(ctx, true, BootstrapPolicy{})
}

func (p *Pool) bootstrap(ctx context.Context, force bool, policy BootstrapPolicy) error {
	// Hold one database-wide session lock across every migration phase,
	// including the post-transaction online repairs and final readiness marker.
	// The lock connection must stay outside a transaction: CREATE INDEX
	// CONCURRENTLY waits for older transactions, so a transaction-scoped lock
	// held by this same Bootstrap lifecycle can make that phase wait on itself.
	// A direct connection also leaves a MaxConns=1 application pool available
	// for the migration work. The key is distinct from shorter phase locks.
	lockConn, err := p.acquireBootstrapLifecycleLock(ctx)
	if err != nil {
		return err
	}
	defer releaseBootstrapLifecycleLock(lockConn)
	// A replica that waited for another process must not replay the entire DDL
	// program after the first process has already published the current marker.
	// Apart from wasting startup time, replaying ALTER/GRANT statements while
	// that first replica begins serving traffic can form table-lock deadlocks.
	// Version changes invalidate the marker, so real upgrades still run exactly
	// once under the lifecycle lock.
	current, err := p.bootstrapMarkerCurrent(ctx)
	if err != nil {
		return err
	}
	source, err := p.InspectMigrationSource(ctx)
	if err != nil {
		return err
	}
	invalidatedCurrent := current && force
	if current && !force {
		// A look-alike current marker is not a sufficient startup gate. It must
		// be backed by the Go migration audit and stable database identity;
		// native+marker hybrids therefore fail even on the no-op fast path.
		if sourceErr := validateBootstrapSource(source, BootstrapPolicy{}); sourceErr != nil {
			return sourceErr
		}
		if source.Kind != MigrationSourceGo || !source.GoOwnershipProven || source.GoVersion != CurrentBootstrapVersion || source.GoStatus != "COMPLETED" {
			return unsafeMigrationSourceError("current migration marker is not backed by a completed Go ownership audit")
		}
		// A current no-op never requires a new backup or rollback
		// acknowledgement. If the caller supplied a snapshot fingerprint,
		// however, it is still a security assertion and must match.
		if expected := strings.TrimSpace(policy.ExpectedSourceFingerprint); expected != "" && !fingerprintsEqual(expected, source.Fingerprint) {
			return unsafeMigrationSourceError("migration source fingerprint mismatch: found %s", source.Fingerprint)
		}
		return p.verifyBootstrapInvariants(ctx)
	}
	if sourceErr := validateBootstrapSource(source, policy); sourceErr != nil {
		return sourceErr
	}
	legacyQueueSourceVersion := ""
	if source.Kind == MigrationSourceGo && source.GoOwnershipProven {
		legacyQueueSourceVersion = source.GoVersion
	}
	// Validate an existing queue namespace before recording a migration attempt
	// or invalidating a current marker. Queue DDL has its own ownership marker;
	// the main Storage audit alone must not authorize taking over another
	// application's pgboss_v10 schema.
	if err := p.validateQueueBootstrapSource(ctx, legacyQueueSourceVersion); err != nil {
		return err
	}
	migrationAttemptID, err := p.recordExistingMigrationAttempt(ctx, source, policy)
	if err != nil {
		return err
	}
	// RepairBootstrap is allowed to run against a database that currently
	// advertises this exact version. Fence runtime startup before the first
	// repair phase (including pg-boss): otherwise an early failure could leave
	// the old COMPLETED marker in place and make RequireCurrentBootstrap fail
	// open while the schema is known to need repair.
	if invalidatedCurrent {
		if err := p.invalidateBootstrapMarker(ctx); err != nil {
			p.markMigrationAttemptFailed(migrationAttemptID, err)
			return err
		}
	}

	if err := p.superWithTxOptions(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:bootstrap',0))`); err != nil {
			return fmt.Errorf("lock storage bootstrap: %w", err)
		}
		verifiedSource, err := inspectMigrationSource(ctx, tx)
		if err != nil {
			return err
		}
		// Repair intentionally invalidates the current marker before entering
		// this transaction. Every ordinary migration must still match the exact
		// snapshot validated before queue bootstrap; this closes the application
		// TOCTOU window without weakening the native/unknown refusal.
		if !invalidatedCurrent && !fingerprintsEqual(source.Fingerprint, verifiedSource.Fingerprint) {
			return unsafeMigrationSourceError("migration source changed after preflight: expected %s, found %s", source.Fingerprint, verifiedSource.Fingerprint)
		}
		verifiedPolicy := policy
		if invalidatedCurrent {
			// The source fingerprint was already approved before Repair removed
			// the marker. Re-check ownership here, but do not compare the now
			// intentionally different marker fingerprint to the old value.
			verifiedPolicy = BootstrapPolicy{}
		}
		if sourceErr := validateBootstrapSource(verifiedSource, verifiedPolicy); sourceErr != nil {
			return sourceErr
		}
		_, err = tx.Exec(ctx, `
create extension if not exists pgcrypto;
create schema if not exists storage;
do $$ begin
  if not exists (
    select 1 from pg_type t join pg_namespace n on n.oid=t.typnamespace
    where n.nspname='storage' and t.typname='buckettype'
  ) then
    create type storage.BucketType as enum ('STANDARD','ANALYTICS','VECTOR');
  end if;
end $$;
do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'anon') then create role anon nologin noinherit; end if;
  if not exists (select 1 from pg_roles where rolname = 'authenticated') then create role authenticated nologin noinherit; end if;
  if not exists (select 1 from pg_roles where rolname = 'service_role') then create role service_role nologin noinherit bypassrls; end if;
end $$;
create table if not exists storage.buckets (
  id text primary key,
  name text not null unique,
  owner uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  public boolean not null default false,
  file_size_limit bigint,
  allowed_mime_types text[],
  owner_id text,
  type storage.BucketType not null default 'STANDARD'
);
do $migration$
begin
  if exists (
    select 1 from information_schema.columns
    where table_schema='storage' and table_name='buckets' and column_name='type'
      and udt_name <> 'buckettype'
  ) then
    alter table storage.buckets alter column type drop default;
    alter table storage.buckets alter column type type storage.BucketType
      using type::text::storage.BucketType;
    alter table storage.buckets alter column type set default 'STANDARD';
  end if;
end
$migration$;
create table if not exists storage.objects (
  id uuid primary key default gen_random_uuid(),
  bucket_id text not null references storage.buckets(id),
  name text not null,
  owner uuid,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  last_accessed_at timestamptz not null default now(),
  metadata jsonb not null default '{}'::jsonb,
  version text not null default gen_random_uuid()::text,
  owner_id text,
  user_metadata jsonb,
  unique(bucket_id, name)
);
create index if not exists objects_name_prefix_idx on storage.objects (name text_pattern_ops);
alter table storage.buckets enable row level security;
alter table storage.objects enable row level security;
create table if not exists storage.tus_uploads (
  id uuid primary key,
  bucket_id text not null references storage.buckets(id),
  object_name text not null,
  upload_length bigint not null check (upload_length >= 0),
  upload_offset bigint not null default 0 check (upload_offset >= 0),
  content bytea not null default ''::bytea,
  content_type text not null default 'application/octet-stream',
  cache_control text not null default '',
  upsert boolean not null default false,
  owner_id text,
  user_metadata jsonb,
  version text not null default gen_random_uuid()::text,
  completed_at timestamptz,
  terminating_at timestamptz,
  expires_at timestamptz not null default (now()+interval '1 hour'),
  created_at timestamptz not null default now()
);
alter table storage.tus_uploads add column if not exists version text;
update storage.tus_uploads set version=gen_random_uuid()::text where version is null or version='';
alter table storage.tus_uploads alter column version set default gen_random_uuid()::text;
alter table storage.tus_uploads alter column version set not null;
alter table storage.tus_uploads add column if not exists completed_at timestamptz;
alter table storage.tus_uploads add column if not exists terminating_at timestamptz;
alter table storage.tus_uploads add column if not exists owner_id text;
alter table storage.tus_uploads add column if not exists user_metadata jsonb;
alter table storage.tus_uploads add column if not exists expires_at timestamptz;
update storage.tus_uploads set expires_at=created_at+interval '1 hour' where expires_at is null;
alter table storage.tus_uploads alter column expires_at set default (now()+interval '1 hour');
alter table storage.tus_uploads alter column expires_at set not null;
create index if not exists tus_uploads_expiration_idx
  on storage.tus_uploads(expires_at,id) where completed_at is null;
create table if not exists storage.tus_upload_chunks (
  id uuid primary key default gen_random_uuid(),
  upload_id uuid not null references storage.tus_uploads(id) on delete cascade,
  chunk_offset bigint not null check (chunk_offset >= 0),
  size bigint not null check (size >= 0),
  object_key text not null,
  created_at timestamptz not null default now(),
  unique(upload_id, chunk_offset)
);

-- Versions before go-storage-bootstrap-v3 stored S3 multipart bytes in a
-- bespoke bytea relation and used UUID upload IDs. Those sessions cannot be
-- resumed against a backend multipart session that never existed. Fail closed
-- when any are still active so operators can drain/abort them explicitly;
-- silently deleting in-flight uploads during process startup is unsafe.
do $migration$
begin
  -- Block legacy writers before deciding that the old relations are empty.
  -- Bootstrap runs in one transaction, so these locks remain held through the
  -- DROP/ALTER below and close the rolling-upgrade check/use race.
  if to_regclass('storage.s3_multipart_uploads') is not null then
    execute 'lock table storage.s3_multipart_uploads in access exclusive mode';
  end if;
  if to_regclass('storage.s3_multipart_upload_parts') is not null then
    execute 'lock table storage.s3_multipart_upload_parts in access exclusive mode';
  end if;
  if to_regclass('storage.s3_multipart_upload_parts') is not null then
    if exists (select 1 from storage.s3_multipart_uploads limit 1)
       or exists (select 1 from storage.s3_multipart_upload_parts limit 1) then
      raise exception 'legacy Go multipart uploads must be drained before bootstrap-v3 migration';
    end if;
    drop table storage.s3_multipart_upload_parts;
  end if;
  if exists (
    select 1 from information_schema.columns
    where table_schema='storage' and table_name='s3_multipart_uploads' and column_name='object_name'
  ) then
    if exists (select 1 from storage.s3_multipart_uploads limit 1) then
      raise exception 'legacy Go multipart uploads must be drained before bootstrap-v3 migration';
    end if;
    alter table storage.s3_multipart_uploads rename column object_name to key;
    alter table storage.s3_multipart_uploads alter column id type text using id::text;
    alter table storage.s3_multipart_uploads add column if not exists in_progress_size bigint not null default 0;
    alter table storage.s3_multipart_uploads add column if not exists upload_signature text not null default '';
    alter table storage.s3_multipart_uploads add column if not exists version text not null default gen_random_uuid()::text;
    alter table storage.s3_multipart_uploads add column if not exists owner_id text;
    alter table storage.s3_multipart_uploads add column if not exists metadata jsonb;
  end if;
end
$migration$;
create table if not exists storage.s3_multipart_uploads (
  id text primary key,
  in_progress_size bigint not null default 0,
  upload_signature text not null,
  bucket_id text not null references storage.buckets(id),
  key text collate "C" not null,
  version text not null,
  owner_id text,
  user_metadata jsonb,
  metadata jsonb,
  created_at timestamptz not null default now()
);
alter table storage.s3_multipart_uploads add column if not exists user_metadata jsonb;
alter table storage.s3_multipart_uploads add column if not exists metadata jsonb;
create table if not exists storage.s3_multipart_uploads_parts (
  id uuid primary key default gen_random_uuid(),
  upload_id text not null references storage.s3_multipart_uploads(id) on delete cascade,
  size bigint not null default 0,
  part_number integer not null check (part_number between 1 and 10000),
  bucket_id text not null references storage.buckets(id),
  key text collate "C" not null,
  etag text not null,
  owner_id text,
  version text not null,
  created_at timestamptz not null default now(),
  unique(upload_id, part_number)
);
-- Native 0021 includes created_at, but early Go/native-derived installations
-- may already have this relation without it. Use the parent upload timestamp as
-- the best available historical value before enforcing the native invariant.
alter table storage.s3_multipart_uploads_parts add column if not exists created_at timestamptz;
update storage.s3_multipart_uploads_parts p
set created_at=coalesce(u.created_at,now())
from storage.s3_multipart_uploads u
where p.upload_id=u.id and p.created_at is null;
update storage.s3_multipart_uploads_parts set created_at=now() where created_at is null;
alter table storage.s3_multipart_uploads_parts alter column created_at set default now();
alter table storage.s3_multipart_uploads_parts alter column created_at set not null;
create index if not exists idx_multipart_parts_upload_number
  on storage.s3_multipart_uploads_parts(upload_id,part_number);
-- Provider multipart calls can run for minutes and must never hold a database
-- transaction open. Durable leases fence same-part writes and make terminal
-- complete/abort operations mutually exclusive with every in-flight part.
-- Expired rows are recovered by the next operation after a crashed process.
create table if not exists storage.s3_multipart_upload_leases (
  upload_id text not null references storage.s3_multipart_uploads(id) on delete cascade,
  part_number integer not null check (part_number between 0 and 10000),
  token uuid not null,
  kind text not null check (kind in ('part','complete','abort')),
  expires_at timestamptz not null,
  created_at timestamptz not null default now(),
  primary key(upload_id, part_number),
  check ((part_number = 0 and kind in ('complete','abort')) or (part_number > 0 and kind = 'part'))
);
create index if not exists idx_multipart_uploads_list
  on storage.s3_multipart_uploads(bucket_id, (key collate "C"), created_at asc);
create table if not exists storage.vector_buckets (
  name text primary key,
  created_at timestamptz not null default now()
);
create table if not exists storage.vector_indexes (
  bucket_name text not null references storage.vector_buckets(name) on delete cascade,
  name text not null,
  data_type text not null,
  dimension integer not null check (dimension > 0),
  distance_metric text not null,
  non_filterable_metadata_keys text[] not null default '{}',
  created_at timestamptz not null default now(),
  primary key (bucket_name, name)
);
create table if not exists storage.vectors (
  bucket_name text not null,
  index_name text not null,
  key text not null,
  data jsonb not null,
  metadata jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key (bucket_name, index_name, key),
  foreign key (bucket_name, index_name) references storage.vector_indexes(bucket_name, name) on delete cascade
);
-- Versions before go-storage-bootstrap-v2 used a bespoke Iceberg schema. Keep
-- those rows in explicitly named backup tables and copy them into the native
-- Storage relation shape below. The backup is intentionally retained until a
-- separate, operator-approved cleanup after reconciliation.
do $migration$
begin
  if exists (
    select 1 from information_schema.columns
    where table_schema='storage' and table_name='iceberg_namespaces' and column_name='catalog_name'
  ) and to_regclass('storage.go_legacy_iceberg_namespaces') is null then
    alter table storage.iceberg_tables rename to go_legacy_iceberg_tables;
    alter table storage.iceberg_namespaces rename to go_legacy_iceberg_namespaces;
    alter table storage.iceberg_catalogs rename to go_legacy_iceberg_catalogs;

    if to_regclass('storage.iceberg_tables_pkey') is not null then
      alter index storage.iceberg_tables_pkey rename to go_legacy_iceberg_tables_pkey;
    end if;
    if to_regclass('storage.iceberg_namespaces_pkey') is not null then
      alter index storage.iceberg_namespaces_pkey rename to go_legacy_iceberg_namespaces_pkey;
    end if;
    if to_regclass('storage.iceberg_catalogs_pkey') is not null then
      alter index storage.iceberg_catalogs_pkey rename to go_legacy_iceberg_catalogs_pkey;
    end if;
    if to_regclass('storage.iceberg_catalogs_name_key') is not null then
      alter index storage.iceberg_catalogs_name_key rename to go_legacy_iceberg_catalogs_name_key;
    end if;
  end if;
end
$migration$;

-- Native single-tenant Iceberg metastore shape (Storage migrations 0038,
-- 0047 and 0048). remote_name/metadata_cache are compatibility columns used
-- only to migrate resources created by the pre-v2 Go implementation.
create table if not exists storage.buckets_analytics (
  id uuid primary key default gen_random_uuid(),
  name text not null,
  type storage.BucketType not null default 'ANALYTICS',
  format text not null default 'ICEBERG',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  deleted_at timestamptz
);
create unique index if not exists buckets_analytics_unique_name_idx
  on storage.buckets_analytics(name) where deleted_at is null;

create table if not exists storage.iceberg_namespaces (
  id uuid primary key default gen_random_uuid(),
  catalog_id uuid not null references storage.buckets_analytics(id) on delete cascade,
  bucket_name text not null,
  name text collate "C" not null,
  metadata jsonb not null default '{}'::jsonb,
  remote_name text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique(catalog_id, name)
);
alter table storage.iceberg_namespaces add column if not exists metadata jsonb not null default '{}'::jsonb;
alter table storage.iceberg_namespaces add column if not exists remote_name text;

create table if not exists storage.iceberg_tables (
  id uuid primary key default gen_random_uuid(),
  namespace_id uuid not null references storage.iceberg_namespaces(id) on delete cascade,
  catalog_id uuid not null references storage.buckets_analytics(id) on delete cascade,
  bucket_name text not null,
  name text collate "C" not null,
  location text not null,
  remote_table_id text,
  shard_key text,
  shard_id text,
  coordination_shard_id bigint,
  metadata_cache jsonb not null default '{}'::jsonb,
  metadata_location text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique(catalog_id, namespace_id, name),
  unique(location)
);
alter table storage.iceberg_tables add column if not exists remote_table_id text;
alter table storage.iceberg_tables add column if not exists shard_key text;
alter table storage.iceberg_tables add column if not exists shard_id text;
alter table storage.iceberg_tables add column if not exists coordination_shard_id bigint;
alter table storage.iceberg_tables add column if not exists metadata_cache jsonb not null default '{}'::jsonb;
alter table storage.iceberg_tables add column if not exists metadata_location text;
do $migration$
begin
  if exists (
    select 1 from pg_constraint
    where conrelid='storage.iceberg_tables'::regclass
      and conname='iceberg_tables_namespace_id_fkey' and confdeltype<>'c'
  ) then
    alter table storage.iceberg_tables drop constraint iceberg_tables_namespace_id_fkey;
    alter table storage.iceberg_tables add constraint iceberg_tables_namespace_id_fkey
      foreign key(namespace_id) references storage.iceberg_namespaces(id) on delete cascade;
  end if;
end
$migration$;

-- Native multitenant control-plane metastore. In single-tenant mode these
-- tables remain empty; in multitenant mode all catalog coordination happens
-- here while the tenant database owns storage.buckets_analytics.
--
-- Storage multitenant migration 0023 changed the catalog identity from the
-- catalog name stored in iceberg_catalogs.id to a generated UUID. Upgrade that
-- old relation shape before any statement below references the new columns.
-- The tenant predicate on both backfills is intentional: catalog names are
-- unique only within a tenant.
do $migration$
declare
  legacy_catalog_shape boolean;
  legacy_namespace_shape boolean;
  legacy_table_shape boolean;
  catalog_id_type text;
  namespace_catalog_id_type text;
  table_catalog_id_type text;
begin
  if to_regclass('public.iceberg_catalogs') is null then
    return;
  end if;

  select not exists (
    select 1 from information_schema.columns
    where table_schema='public' and table_name='iceberg_catalogs' and column_name='name'
  ) into legacy_catalog_shape;
  select to_regclass('public.iceberg_namespaces') is not null and (
    not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_namespaces' and column_name='bucket_name'
    ) or not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_namespaces' and column_name='catalog_id'
    )
  ) into legacy_namespace_shape;
  select to_regclass('public.iceberg_tables') is not null and (
    not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_tables' and column_name='bucket_name'
    ) or not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_tables' and column_name='catalog_id'
    )
  ) into legacy_table_shape;

  if legacy_catalog_shape or legacy_namespace_shape or legacy_table_shape then
    drop index if exists public.idx_iceberg_namespaces_bucket_id;
    drop index if exists public.idx_iceberg_tables_tenant_namespace_id;
    drop index if exists public.idx_iceberg_tables_tenant_location;
    drop index if exists public.idx_iceberg_tables_location;
  end if;

  if legacy_catalog_shape then
    select udt_name into catalog_id_type
    from information_schema.columns
    where table_schema='public' and table_name='iceberg_catalogs' and column_name='id';
    if catalog_id_type is distinct from 'text' then
      raise exception 'cannot upgrade public.iceberg_catalogs: legacy id is %, expected text', catalog_id_type;
    end if;
    alter table public.iceberg_catalogs drop constraint if exists iceberg_catalogs_pkey;
    alter table public.iceberg_catalogs rename column id to name;
  end if;

  alter table public.iceberg_catalogs add column if not exists id uuid default gen_random_uuid();
  select udt_name into catalog_id_type
  from information_schema.columns
  where table_schema='public' and table_name='iceberg_catalogs' and column_name='id';
  if catalog_id_type is distinct from 'uuid' then
    raise exception 'cannot upgrade public.iceberg_catalogs: id is %, expected uuid', catalog_id_type;
  end if;
  update public.iceberg_catalogs set id=gen_random_uuid() where id is null;
  alter table public.iceberg_catalogs alter column id set default gen_random_uuid();
  alter table public.iceberg_catalogs alter column id set not null;
  alter table public.iceberg_catalogs alter column name set not null;
  alter table public.iceberg_catalogs add column if not exists deleted_at timestamptz null;
  if not exists (
    select 1 from pg_constraint
    where conrelid='public.iceberg_catalogs'::regclass and contype='p'
  ) then
    alter table public.iceberg_catalogs
      add constraint iceberg_catalogs_pkey primary key(id);
  elsif not exists (
    select 1 from pg_constraint
    where conrelid='public.iceberg_catalogs'::regclass
      and contype='p' and pg_get_constraintdef(oid)='PRIMARY KEY (id)'
  ) then
    raise exception 'cannot upgrade public.iceberg_catalogs: unexpected primary key';
  end if;

  if to_regclass('public.iceberg_namespaces') is not null then
    if not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_namespaces' and column_name='bucket_name'
    ) then
      if not exists (
        select 1 from information_schema.columns
        where table_schema='public' and table_name='iceberg_namespaces' and column_name='bucket_id'
      ) then
        raise exception 'cannot upgrade public.iceberg_namespaces: bucket_id is missing';
      end if;
      alter table public.iceberg_namespaces rename column bucket_id to bucket_name;
    end if;
    alter table public.iceberg_namespaces add column if not exists catalog_id uuid;
    select udt_name into namespace_catalog_id_type
    from information_schema.columns
    where table_schema='public' and table_name='iceberg_namespaces' and column_name='catalog_id';
    if namespace_catalog_id_type is distinct from 'uuid' then
      raise exception 'cannot upgrade public.iceberg_namespaces: catalog_id is %, expected uuid', namespace_catalog_id_type;
    end if;
    update public.iceberg_namespaces n
    set catalog_id=c.id
    from public.iceberg_catalogs c
    where n.catalog_id is null and c.tenant_id=n.tenant_id
      and c.name=n.bucket_name and c.deleted_at is null;
    if exists (select 1 from public.iceberg_namespaces where catalog_id is null) then
      raise exception 'cannot upgrade public.iceberg_namespaces: catalog backfill left orphan rows';
    end if;
    alter table public.iceberg_namespaces alter column catalog_id set not null;
    if not exists (
      select 1 from pg_constraint
      where conrelid='public.iceberg_namespaces'::regclass
        and conname='iceberg_namespaces_catalog_id_fkey'
        and confrelid='public.iceberg_catalogs'::regclass
        and confdeltype='c' and confupdtype='c'
    ) then
      alter table public.iceberg_namespaces drop constraint if exists iceberg_namespaces_catalog_id_fkey;
      alter table public.iceberg_namespaces
        add constraint iceberg_namespaces_catalog_id_fkey foreign key(catalog_id)
        references public.iceberg_catalogs(id) on delete cascade on update cascade;
    end if;
  end if;

  if to_regclass('public.iceberg_tables') is not null then
    if not exists (
      select 1 from information_schema.columns
      where table_schema='public' and table_name='iceberg_tables' and column_name='bucket_name'
    ) then
      if not exists (
        select 1 from information_schema.columns
        where table_schema='public' and table_name='iceberg_tables' and column_name='bucket_id'
      ) then
        raise exception 'cannot upgrade public.iceberg_tables: bucket_id is missing';
      end if;
      alter table public.iceberg_tables rename column bucket_id to bucket_name;
    end if;
    alter table public.iceberg_tables add column if not exists catalog_id uuid;
    select udt_name into table_catalog_id_type
    from information_schema.columns
    where table_schema='public' and table_name='iceberg_tables' and column_name='catalog_id';
    if table_catalog_id_type is distinct from 'uuid' then
      raise exception 'cannot upgrade public.iceberg_tables: catalog_id is %, expected uuid', table_catalog_id_type;
    end if;
    update public.iceberg_tables t
    set catalog_id=c.id
    from public.iceberg_catalogs c
    where t.catalog_id is null and c.tenant_id=t.tenant_id
      and c.name=t.bucket_name and c.deleted_at is null;
    if exists (select 1 from public.iceberg_tables where catalog_id is null) then
      raise exception 'cannot upgrade public.iceberg_tables: catalog backfill left orphan rows';
    end if;
    alter table public.iceberg_tables alter column catalog_id set not null;
    if not exists (
      select 1 from pg_constraint
      where conrelid='public.iceberg_tables'::regclass
        and conname='iceberg_tables_catalog_id_fkey'
        and confrelid='public.iceberg_catalogs'::regclass
        and confdeltype='c' and confupdtype='c'
    ) then
      alter table public.iceberg_tables drop constraint if exists iceberg_tables_catalog_id_fkey;
      alter table public.iceberg_tables
        add constraint iceberg_tables_catalog_id_fkey foreign key(catalog_id)
        references public.iceberg_catalogs(id) on delete cascade on update cascade;
    end if;
    if not exists (
      select 1 from pg_constraint
      where conrelid='public.iceberg_tables'::regclass
        and conname='iceberg_tables_namespace_id_fkey'
        and confrelid='public.iceberg_namespaces'::regclass and confdeltype='r'
    ) then
      alter table public.iceberg_tables drop constraint if exists iceberg_tables_namespace_id_fkey;
      alter table public.iceberg_tables
        add constraint iceberg_tables_namespace_id_fkey foreign key(namespace_id)
        references public.iceberg_namespaces(id) on delete restrict;
    end if;
  end if;

  if legacy_catalog_shape or legacy_namespace_shape or legacy_table_shape then
    create unique index if not exists iceberg_catalogs_unique_name_idx
      on public.iceberg_catalogs(tenant_id,name) where deleted_at is null;
    if to_regclass('public.iceberg_namespaces') is not null then
      create unique index if not exists idx_iceberg_namespaces_bucket_id
        on public.iceberg_namespaces(tenant_id,catalog_id,name);
    end if;
    if to_regclass('public.iceberg_tables') is not null then
      create unique index if not exists idx_iceberg_tables_tenant_namespace_id
        on public.iceberg_tables(tenant_id,namespace_id,catalog_id,name);
      create unique index if not exists idx_iceberg_tables_tenant_location
        on public.iceberg_tables(tenant_id,location);
      create unique index if not exists idx_iceberg_tables_location
        on public.iceberg_tables(location);
    end if;
  end if;
end
$migration$;

create table if not exists public.iceberg_catalogs (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null,
  name text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  deleted_at timestamptz
);
create unique index if not exists iceberg_catalogs_name_deleted_at_idx
  on public.iceberg_catalogs(tenant_id, name) where deleted_at is null;
create table if not exists public.iceberg_namespaces (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null,
  bucket_name text not null,
  catalog_id uuid not null references public.iceberg_catalogs(id) on delete cascade on update cascade,
  name text collate "C" not null,
  metadata jsonb not null default '{}'::jsonb,
  remote_name text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique(tenant_id, catalog_id, name)
);
create table if not exists public.iceberg_tables (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null,
  namespace_id uuid not null references public.iceberg_namespaces(id) on delete restrict,
  catalog_id uuid not null references public.iceberg_catalogs(id) on delete cascade on update cascade,
  bucket_name text not null,
  name text collate "C" not null,
  location text not null,
  remote_table_id text,
  shard_key text,
  shard_id bigint,
  metadata_cache jsonb not null default '{}'::jsonb,
  metadata_location text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  unique(tenant_id, catalog_id, namespace_id, name),
  unique(location)
);
alter table public.iceberg_namespaces add column if not exists metadata jsonb not null default '{}'::jsonb;
alter table public.iceberg_namespaces add column if not exists remote_name text;
alter table public.iceberg_tables add column if not exists remote_table_id text;
alter table public.iceberg_tables add column if not exists shard_key text;
alter table public.iceberg_tables add column if not exists shard_id bigint;
alter table public.iceberg_tables add column if not exists metadata_cache jsonb not null default '{}'::jsonb;
alter table public.iceberg_tables add column if not exists metadata_location text;

-- Native shard/reservation state machine. A slot remains reusable after a
-- resource is removed; reservations have leases and explicit lifecycle state.
create table if not exists public.shard (
  id bigserial primary key,
  kind text not null,
  shard_key text not null,
  capacity integer not null default 10000,
  next_slot integer not null default 0,
  status text not null default 'active' check (status in ('active','draining','disabled')),
  created_at timestamptz not null default now(),
  unique(kind, shard_key),
  check (capacity > 0 and capacity >= next_slot)
);
create table if not exists public.shard_slots (
  shard_id bigint not null references public.shard(id) on delete cascade,
  slot_no integer not null,
  tenant_id text,
  resource_id text,
  primary key(shard_id, slot_no)
);
create table if not exists public.shard_reservation (
  id uuid primary key default gen_random_uuid(),
  kind text not null,
  tenant_id text,
  resource_id text not null,
  shard_id bigint not null,
  slot_no integer not null,
  status text not null default 'pending' check (status in ('pending','confirmed','expired','cancelled')),
  lease_expires_at timestamptz not null,
  created_at timestamptz not null default now(),
  unique(shard_id, slot_no),
  foreign key(shard_id, slot_no) references public.shard_slots(shard_id, slot_no) on delete restrict
);
create index if not exists shard_slots_used_idx on public.shard_slots(shard_id) where resource_id is not null;
create index if not exists shard_slots_free_idx on public.shard_slots(shard_id, slot_no) where resource_id is null;
create index if not exists shard_reservation_active_slot_idx on public.shard_reservation(shard_id, slot_no, lease_expires_at) where status='pending';
create index if not exists shard_slots_tenant_id_idx on public.shard_slots(tenant_id);
create index if not exists shard_reservation_tenant_id_idx on public.shard_reservation(tenant_id);
create index if not exists shard_slots_tenant_resource_idx on public.shard_slots(tenant_id, shard_id) where resource_id is not null;
create unique index if not exists shard_reservation_kind_resource_confirmed_idx
  on public.shard_reservation(tenant_id,kind,resource_id);
-- Native multitenant migration 0025 records a completed upgrade by event_id.
-- Pre-v2 Go builds used a bespoke state-machine row; convert only completed
-- markers and let interrupted upgrades run again.
do $migration$
begin
  if exists (
    select 1 from information_schema.columns
    where table_schema='public' and table_name='event_upgrades' and column_name='name'
  ) then
    create table if not exists public.go_legacy_event_upgrades (
      name text,
      status text,
      started_at timestamptz,
      completed_at timestamptz,
      details jsonb
    );
    insert into public.go_legacy_event_upgrades(name,status,started_at,completed_at,details)
    select name,status,started_at,completed_at,details from public.event_upgrades
    where not exists (
      select 1 from public.go_legacy_event_upgrades old where old.name=event_upgrades.name
    );

    alter table public.event_upgrades add column if not exists id serial;
    alter table public.event_upgrades add column if not exists event_id text;
    alter table public.event_upgrades add column if not exists created_at timestamptz not null default now();
    update public.event_upgrades set event_id=name where lower(status)='completed';
    delete from public.event_upgrades where event_id is null;
    alter table public.event_upgrades alter column event_id set not null;
    alter table public.event_upgrades drop constraint if exists event_upgrades_pkey;
    alter table public.event_upgrades drop column name;
    alter table public.event_upgrades drop column status;
    alter table public.event_upgrades drop column started_at;
    alter table public.event_upgrades drop column completed_at;
    alter table public.event_upgrades drop column details;
    alter table public.event_upgrades add constraint event_upgrades_pkey primary key(id);
    alter table public.event_upgrades add constraint event_upgrades_event_id_key unique(event_id);
  end if;
end
$migration$;
create table if not exists public.event_upgrades (
  id serial primary key,
  event_id text not null unique,
  created_at timestamptz not null default now()
);

-- Idempotent import of the pre-v2 Go rows. The legacy remote namespace is
-- retained because it cannot be derived from the newly assigned native UUID.
do $migration$
begin
  if to_regclass('storage.go_legacy_iceberg_catalogs') is not null then
    execute $copy$
      insert into storage.buckets_analytics(id,name,created_at,updated_at)
      select id,name,created_at,created_at from storage.go_legacy_iceberg_catalogs
      on conflict do nothing
    $copy$;
    execute $copy$
      insert into storage.iceberg_namespaces(catalog_id,bucket_name,name,metadata,remote_name)
      select c.id,n.catalog_name,n.name,n.properties,n.remote_name
      from storage.go_legacy_iceberg_namespaces n
      join storage.buckets_analytics c on c.name=n.catalog_name and c.deleted_at is null
      on conflict(catalog_id,name) do update set
        metadata=storage.iceberg_namespaces.metadata || excluded.metadata,
        remote_name=coalesce(storage.iceberg_namespaces.remote_name,excluded.remote_name)
    $copy$;
    execute $copy$
      insert into storage.iceberg_tables(catalog_id,bucket_name,namespace_id,name,location,remote_table_id,shard_key,shard_id,metadata_cache,metadata_location)
      select c.id,t.catalog_name,n.id,t.name,t.metadata_location,t.remote_table_id,t.shard_key,t.shard_key,t.metadata,t.metadata_location
      from storage.go_legacy_iceberg_tables t
      join storage.buckets_analytics c on c.name=t.catalog_name and c.deleted_at is null
      join storage.iceberg_namespaces n on n.catalog_id=c.id and n.name=t.namespace_name
      on conflict(catalog_id,namespace_id,name) do nothing
    $copy$;
  end if;
end
$migration$;

-- Carry pre-v2 confirmed allocations into the native sharding state. The
-- old tables remain available as a reconciliation audit trail.
do $migration$
begin
  if to_regclass('storage.iceberg_shards') is not null
     and to_regclass('storage.iceberg_reservations') is not null then
    -- Coordinate with live reservation/reconciliation transactions. Legacy
    -- rows are an import source only; once a resource has a native allocation,
    -- that native allocation is authoritative across Bootstrap replays.
    perform pg_advisory_xact_lock(hashtext('go-storage:iceberg-shards')::bigint);
    execute $copy$
      insert into public.shard(kind,shard_key,capacity,next_slot,status)
      select 'iceberg-table',shard_key,capacity,next_slot,'active'
      from storage.iceberg_shards
      on conflict(kind,shard_key) do update set
        capacity=greatest(public.shard.capacity,excluded.capacity),
        next_slot=greatest(public.shard.next_slot,excluded.next_slot)
    $copy$;
    execute $copy$
      with legacy_allocations as (
        select s.id as shard_id,r.slot_no,'default'::text as tenant_id,
               'iceberg-table::'||c.id::text||'::'||n.id::text||'/'||r.table_name as resource_id
        from storage.iceberg_reservations r
        join public.shard s on s.kind='iceberg-table' and s.shard_key=r.shard_key
        join storage.buckets_analytics c on c.name=r.catalog_name and c.deleted_at is null
        join storage.iceberg_namespaces n on n.catalog_id=c.id and n.name=r.namespace_name
      )
      insert into public.shard_slots(shard_id,slot_no,tenant_id,resource_id)
      select legacy.shard_id,legacy.slot_no,legacy.tenant_id,legacy.resource_id
      from legacy_allocations legacy
      where not exists (
        select 1 from public.shard_slots authoritative
        where authoritative.tenant_id=legacy.tenant_id
          and authoritative.resource_id=legacy.resource_id
      )
      on conflict(shard_id,slot_no) do update set
        tenant_id=excluded.tenant_id,resource_id=excluded.resource_id
      where public.shard_slots.resource_id is null
        and not exists (
          select 1 from public.shard_reservation occupied
          where occupied.shard_id=public.shard_slots.shard_id
            and occupied.slot_no=public.shard_slots.slot_no
        )
        and not exists (
          select 1 from public.shard_slots authoritative
          where authoritative.tenant_id=excluded.tenant_id
            and authoritative.resource_id=excluded.resource_id
        )
    $copy$;
    execute $copy$
      insert into public.shard_reservation(kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
      select 'iceberg-table','default',sl.resource_id,sl.shard_id,sl.slot_no,'confirmed',now()+interval '100 years'
      from public.shard_slots sl
      where sl.tenant_id='default' and sl.resource_id like 'iceberg-table::%'
      on conflict do nothing
    $copy$;
    execute $copy$
      update storage.iceberg_tables t set
        shard_id=t.shard_key,
        coordination_shard_id=s.id
      from public.shard s
      where s.kind='iceberg-table' and s.shard_key=t.shard_key
        and t.coordination_shard_id is null
    $copy$;
  end if;
end
$migration$;
create table if not exists storage.admin_tenants (
  id text primary key,
  file_size_limit bigint,
  config jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create table if not exists storage.admin_s3_credentials (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null references storage.admin_tenants(id) on delete cascade,
  access_key text not null unique,
  secret_key text not null,
  description text not null default '',
  claims jsonb not null default '{}'::jsonb,
  created_at timestamptz not null default now()
);
create table if not exists storage.admin_jwks (
  kid text primary key,
  tenant_id text not null references storage.admin_tenants(id) on delete cascade,
  kind text not null,
  jwk jsonb not null,
  active boolean not null default true,
  created_at timestamptz not null default now()
);
create unique index if not exists admin_jwks_unique_active_url_signing_key_idx
on storage.admin_jwks(tenant_id)
where active=true and kind='storage-url-signing-key';
-- Stable per-database identity binds a tenant's direct migration URL to its
-- runtime/pool URL. Two independently bootstrapped databases can carry the
-- same migration version, so the marker version alone is not an isolation
-- proof.
create table if not exists storage.go_storage_database_identity (
  singleton boolean primary key default true check(singleton),
  id uuid not null unique default gen_random_uuid()
);
insert into storage.go_storage_database_identity(singleton) values(true)
on conflict(singleton) do nothing;
create table if not exists storage.admin_tenant_migrations (
  tenant_id text primary key references storage.admin_tenants(id) on delete cascade,
  version text not null,
  status text not null default 'completed',
  updated_at timestamptz not null default now()
);
create table if not exists storage.admin_metrics_config (
  name text primary key,
  enabled boolean not null default true,
  updated_at timestamptz not null default now()
);
create or replace function storage.admin_metrics_config_notify_trigger() returns trigger as $$
begin
  perform pg_notify('storage_metrics_update','reload');
  return null;
end;
$$ language plpgsql;
drop trigger if exists admin_metrics_config_notify_trigger on storage.admin_metrics_config;
create trigger admin_metrics_config_notify_trigger
after insert or update or delete on storage.admin_metrics_config
for each statement execute procedure storage.admin_metrics_config_notify_trigger();
-- Every non-noop Go bootstrap records the source fingerprint and an operator
-- supplied recovery point. binary_rollback_safe is deliberately false: an
-- older image must be proven against the resulting schema before traffic can
-- be rolled back to it.
create table if not exists storage.go_storage_migration_history (
  id uuid primary key default gen_random_uuid(),
  source_kind text not null,
  source_fingerprint text not null,
  source_version text,
  target_version text not null,
  backup_reference text,
  binary_rollback_safe boolean not null default false,
  status text not null check (status in ('RUNNING','COMPLETED','FAILED')),
  error text,
  started_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  completed_at timestamptz,
  unique(source_fingerprint,target_version)
);
-- A logged manifest fences reuse of the orphan scanner's unlogged key cache.
-- PostgreSQL truncates unlogged relations after crash recovery; the manifest
-- plus a token-bearing sentinel prevents an empty, truncated cache from being
-- mistaken for a complete snapshot and deleting live metadata.
create table if not exists storage.s3_orphan_scan_snapshots (
  table_name text primary key,
  tenant_id text not null,
  bucket_id text not null,
  before_at timestamptz not null,
  snapshot_token uuid not null,
  expected_rows bigint,
  completed_at timestamptz,
  created_at timestamptz not null default now()
);
insert into storage.admin_tenants(id) values ('default') on conflict (id) do nothing;
-- Invalidate the readiness marker before the post-transaction online repairs.
-- A failed repair must never leave this database advertising the current
-- bootstrap version to runtime processes started with DDL disabled.
delete from storage.admin_tenant_migrations where tenant_id='default';
-- v7 splits the former all-or-nothing http_requests switch into the two
-- Prometheus metric families exposed by the Go runtime. Preserve the legacy
-- value during upgrade, then remove the inert alias.
insert into storage.admin_metrics_config(name,enabled)
select 'storage_http_requests_total',coalesce((select enabled from storage.admin_metrics_config where name='http_requests'),true)
on conflict(name) do nothing;
insert into storage.admin_metrics_config(name,enabled)
select 'storage_http_request_duration_seconds',coalesce((select enabled from storage.admin_metrics_config where name='http_requests'),true)
on conflict(name) do nothing;
delete from storage.admin_metrics_config where name='http_requests';
create or replace function storage.extension(name text)
returns text
language plpgsql
immutable
as $function$
declare
  _parts text[];
  _filename text;
begin
  select string_to_array(name, '/') into _parts;
  select _parts[array_length(_parts, 1)] into _filename;
  return reverse(split_part(reverse(_filename), '.', 1));
end
$function$;
create or replace function storage.foldername(name text)
returns text[]
language plpgsql
immutable
as $function$
declare
  _parts text[];
begin
  select string_to_array(name, '/') into _parts;
  return _parts[1 : array_length(_parts, 1) - 1];
end
$function$;
create or replace function storage.filename(name text)
returns text
language plpgsql
immutable
as $function$
declare
  _parts text[];
begin
  select string_to_array(name, '/') into _parts;
  return _parts[array_length(_parts, 1)];
end
$function$;
create or replace function storage.get_size_by_bucket()
returns table(size bigint, bucket_id text)
language plpgsql
stable
as $function$
begin
  return query
    select sum((metadata->>'size')::bigint)::bigint as size, obj.bucket_id
    from storage.objects as obj
    group by obj.bucket_id;
end
$function$;
create or replace function storage.can_insert_object(bucketid text, name text, owner uuid, metadata jsonb)
returns void
language plpgsql
as $function$
begin
  insert into storage.objects(bucket_id,name,owner,metadata) values(bucketid,name,owner,metadata);
  raise sqlstate 'PT200' using message='ROLLBACK', detail='rollback successful insert';
end
$function$;
create or replace function storage.operation()
returns text
language plpgsql
stable
as $function$
begin
  return current_setting('storage.operation', true);
end
$function$;
create or replace function storage.allow_only_operation(expected_operation text)
returns boolean
language sql
stable
as $function$
  with current_operation as (
    select storage.operation() as raw_operation
  ), normalized as (
    select
      case when raw_operation like 'storage.%' then substr(raw_operation, 9) else raw_operation end as current_operation,
      case when expected_operation like 'storage.%' then substr(expected_operation, 9) else expected_operation end as requested_operation
    from current_operation
  )
  select case
    when requested_operation is null or requested_operation = '' then false
    else coalesce(current_operation = requested_operation, false)
  end
  from normalized;
$function$;
create or replace function storage.allow_any_operation(expected_operations text[])
returns boolean
language sql
stable
as $function$
  with current_operation as (
    select storage.operation() as raw_operation
  ), normalized as (
    select case when raw_operation like 'storage.%' then substr(raw_operation, 9) else raw_operation end as current_operation
    from current_operation
  )
  select exists (
    select 1
    from normalized n
    cross join lateral unnest(expected_operations) as expected_operation
    where expected_operation is not null
      and expected_operation <> ''
      and n.current_operation = case
        when expected_operation like 'storage.%' then substr(expected_operation, 9)
        else expected_operation
      end
  );
$function$;
alter table storage.tus_uploads enable row level security;
alter table storage.tus_upload_chunks enable row level security;
alter table storage.s3_multipart_uploads enable row level security;
alter table storage.s3_multipart_uploads_parts enable row level security;
alter table storage.s3_multipart_upload_leases enable row level security;
alter table storage.buckets_analytics enable row level security;
alter table storage.iceberg_namespaces enable row level security;
alter table storage.iceberg_tables enable row level security;
revoke create on schema storage, public from public, anon, authenticated, service_role;
grant usage on schema storage, public to anon, authenticated, service_role;
grant execute on function storage.extension(text), storage.foldername(text), storage.filename(text),
  storage.get_size_by_bucket(), storage.can_insert_object(text,text,uuid,jsonb), storage.operation(),
  storage.allow_only_operation(text), storage.allow_any_operation(text[])
  to anon, authenticated, service_role;
grant select, insert, update, delete on storage.buckets, storage.objects, storage.vector_buckets, storage.vector_indexes, storage.vectors to anon, authenticated, service_role;
revoke all on storage.tus_uploads, storage.tus_upload_chunks from public, anon, authenticated;
grant all on storage.tus_uploads, storage.tus_upload_chunks to service_role;
revoke all on storage.s3_multipart_uploads, storage.s3_multipart_uploads_parts, storage.s3_multipart_upload_leases from public, anon, authenticated;
grant all on storage.s3_multipart_uploads, storage.s3_multipart_uploads_parts, storage.s3_multipart_upload_leases to service_role;
grant select on storage.s3_multipart_uploads, storage.s3_multipart_uploads_parts to anon, authenticated;
-- Control-plane configuration contains tenant database URLs, JWT secrets, S3
-- credential secrets and private JWK material. It is reachable only through
-- the separately authenticated Admin API and superuser worker transactions;
-- no data-plane PostgreSQL role may read it directly.
revoke all on storage.admin_tenants, storage.admin_s3_credentials, storage.admin_jwks, storage.admin_tenant_migrations, storage.admin_metrics_config, storage.go_storage_database_identity, storage.go_storage_migration_history, storage.s3_orphan_scan_snapshots from public, anon, authenticated, service_role;
revoke all on function storage.admin_metrics_config_notify_trigger() from public, anon, authenticated, service_role;
grant all on storage.buckets_analytics to service_role;
grant all on storage.iceberg_namespaces, storage.iceberg_tables to service_role;
revoke all on storage.iceberg_namespaces, storage.iceberg_tables from anon, authenticated;
grant select on storage.buckets_analytics, storage.iceberg_namespaces, storage.iceberg_tables to anon, authenticated;
-- The public-schema Iceberg/shard tables are control-plane state. Internal
-- code reaches them as the pool owner and must not expose them to a JWT-mapped
-- service_role (which otherwise has BYPASSRLS and could cross tenant bounds).
revoke all on public.iceberg_catalogs, public.iceberg_namespaces, public.iceberg_tables, public.shard, public.shard_slots, public.shard_reservation, public.event_upgrades from public, anon, authenticated, service_role;
revoke all on sequence public.shard_id_seq, public.event_upgrades_id_seq from public, anon, authenticated, service_role;
`)
		if err != nil {
			return fmt.Errorf("bootstrap storage schema: %w", err)
		}
		if err := bootstrapNativeControlPlane(ctx, tx); err != nil {
			return fmt.Errorf("bootstrap native control plane: %w", err)
		}
		if migrationAttemptID == "" {
			attemptID, err := recordMigrationAttemptTx(ctx, tx, verifiedSource, policy)
			if err != nil {
				return err
			}
			migrationAttemptID = attemptID
		}
		return nil
	}); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.bootstrapPgBoss(ctx, legacyQueueSourceVersion); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.ensureNativeVectorMetadataSchema(ctx); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.repairLegacyBucketCascadeConstraints(ctx); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.ensureObjectsBucketNameIndex(ctx); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.ensureTUSRetentionIndex(ctx); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.verifyBootstrapInvariants(ctx); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	if err := p.markBootstrapComplete(ctx, migrationAttemptID); err != nil {
		p.markMigrationAttemptFailed(migrationAttemptID, err)
		return err
	}
	return nil
}

func (p *Pool) bootstrapMarkerCurrent(ctx context.Context) (bool, error) {
	var relation string
	if err := p.pool.QueryRow(ctx, `select coalesce(to_regclass('storage.admin_tenant_migrations')::text,'')`).Scan(&relation); err != nil {
		return false, fmt.Errorf("check storage bootstrap marker relation: %w", err)
	}
	if relation == "" {
		return false, nil
	}
	var current bool
	if err := p.pool.QueryRow(ctx, `
select coalesce(version=$1 and status='COMPLETED',false)
from storage.admin_tenant_migrations
where tenant_id='default'`, CurrentBootstrapVersion).Scan(&current); err != nil {
		if err == pgx.ErrNoRows {
			return false, nil
		}
		return false, fmt.Errorf("check storage bootstrap marker: %w", err)
	}
	return current, nil
}

func (p *Pool) acquireBootstrapLifecycleLock(ctx context.Context) (*pgx.Conn, error) {
	if p == nil || p.pool == nil {
		return nil, fmt.Errorf("acquire storage bootstrap lifecycle lock: PostgreSQL pool is not configured")
	}
	conn, err := pgx.ConnectConfig(ctx, p.pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("open storage bootstrap lifecycle lock connection: %w", err)
	}
	// Do not wait inside pg_advisory_lock(). A PostgreSQL statement waiting for
	// that lock still owns a virtual transaction ID. CREATE INDEX CONCURRENTLY
	// in the current lock holder would then wait for the waiter, while the
	// waiter waits for this session lock: a cross-session deadlock PostgreSQL
	// cannot detect because one edge is the concurrent-index snapshot barrier.
	// Short pg_try_advisory_lock calls finish their implicit transactions before
	// retrying, so queued replicas never block online DDL in the lock holder.
	const retryInterval = 50 * time.Millisecond
	for {
		var acquired bool
		if err := conn.QueryRow(ctx, `select pg_try_advisory_lock(hashtextextended('go-storage:bootstrap-lifecycle',0))`).Scan(&acquired); err != nil {
			_ = conn.Close(context.Background())
			return nil, fmt.Errorf("acquire storage bootstrap lifecycle lock: %w", err)
		}
		if acquired {
			return conn, nil
		}
		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			_ = conn.Close(context.Background())
			return nil, fmt.Errorf("acquire storage bootstrap lifecycle lock: %w", ctx.Err())
		case <-timer.C:
		}
	}
}

func releaseBootstrapLifecycleLock(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	// Closing the direct connection is the authoritative fallback for releasing
	// a session lock. Try an explicit unlock first so normal shutdown does not
	// rely on connection teardown; use a fresh bounded context because the
	// caller's migration context may already be cancelled.
	unlockCtx, cancelUnlock := context.WithTimeout(context.Background(), 5*time.Second)
	_, _ = conn.Exec(unlockCtx, `select pg_advisory_unlock(hashtextextended('go-storage:bootstrap-lifecycle',0))`)
	cancelUnlock()
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
	_ = conn.Close(closeCtx)
	cancelClose()
}

func (p *Pool) markBootstrapComplete(ctx context.Context, migrationAttemptID string) error {
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:bootstrap',0))`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
insert into storage.admin_tenant_migrations(tenant_id,version,status)
values ('default',$1,'COMPLETED')
on conflict (tenant_id) do update
set version=excluded.version,status=excluded.status,updated_at=now()`, CurrentBootstrapVersion)
		if err != nil {
			return err
		}
		if strings.TrimSpace(migrationAttemptID) != "" {
			tag, err := tx.Exec(ctx, `
update storage.go_storage_migration_history
set status='COMPLETED',error=null,updated_at=now(),completed_at=now()
where id=$1::uuid and status='RUNNING'`, migrationAttemptID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("storage migration attempt %s is not running", migrationAttemptID)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("record completed storage bootstrap: %w", err)
	}
	return nil
}

func (p *Pool) invalidateBootstrapMarker(ctx context.Context) error {
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:bootstrap',0))`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `delete from storage.admin_tenant_migrations where tenant_id='default'`)
		return err
	}); err != nil {
		return fmt.Errorf("invalidate completed storage bootstrap marker: %w", err)
	}
	return nil
}

// RequireCurrentBootstrap performs a read-only startup gate. Production
// runtime processes call it with DB_BOOTSTRAP_ON_STARTUP=false so they cannot
// silently create, alter, or repair database objects.
func (p *Pool) RequireCurrentBootstrap(ctx context.Context) error {
	var markerRelation string
	if err := p.pool.QueryRow(ctx, `select coalesce(to_regclass('storage.admin_tenant_migrations')::text,'')`).Scan(&markerRelation); err != nil {
		return fmt.Errorf("check storage schema migration marker: %w", err)
	}
	if markerRelation == "" {
		return fmt.Errorf("storage schema is not initialized: migration marker table is missing; run storage-migrate")
	}

	var version, status *string
	err := p.pool.QueryRow(ctx, `
select version,status
from storage.admin_tenant_migrations
where tenant_id='default'`).Scan(&version, &status)
	if err == pgx.ErrNoRows {
		return fmt.Errorf("storage schema is not current: completed migration marker is missing; run storage-migrate")
	}
	if err != nil {
		return fmt.Errorf("check storage schema migration marker: %w", err)
	}
	if version == nil || *version != CurrentBootstrapVersion {
		found := "<unset>"
		if version != nil {
			found = *version
		}
		return fmt.Errorf("storage schema is not current: found version %q, require %q; run storage-migrate", found, CurrentBootstrapVersion)
	}
	if status == nil || *status != "COMPLETED" {
		found := "<unset>"
		if status != nil {
			found = *status
		}
		return fmt.Errorf("storage schema migration %q is not completed: status %q; run storage-migrate", CurrentBootstrapVersion, found)
	}
	source, err := p.InspectMigrationSource(ctx)
	if err != nil {
		return fmt.Errorf("verify storage schema ownership: %w", err)
	}
	if source.Kind != MigrationSourceGo || !source.GoOwnershipProven {
		return fmt.Errorf("storage schema current marker is not backed by a completed Go ownership audit; run storage-migrate")
	}
	return p.verifyBootstrapInvariants(ctx)
}

type legacyBucketConstraint struct {
	schema     string
	relation   string
	name       string
	definition string
}

// repairLegacyBucketCascadeConstraints upgrades schemas created by early Go
// releases without holding an ACCESS EXCLUSIVE lock while scanning a large
// object table. A second NO ACTION constraint is added NOT VALID, validated
// while normal writes remain available, then atomically swapped into the
// original name in a short lock-time-bounded transaction.
func (p *Pool) repairLegacyBucketCascadeConstraints(ctx context.Context) error {
	pooled, err := p.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire bucket constraint migration connection: %w", err)
	}
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if _, err := conn.Exec(ctx, `select pg_advisory_lock(hashtextextended('go-storage:bucket-fk-noaction',0))`); err != nil {
		return fmt.Errorf("lock bucket constraint migration: %w", err)
	}

	rows, err := conn.Query(ctx, `
select ns.nspname,rel.relname,c.conname,pg_get_constraintdef(c.oid)
from pg_constraint c
join pg_class rel on rel.oid=c.conrelid
join pg_namespace ns on ns.oid=rel.relnamespace
where c.contype='f'
  and c.confrelid='storage.buckets'::regclass
  and c.confdeltype='c'
  and c.conrelid in (
    'storage.objects'::regclass,
    'storage.tus_uploads'::regclass,
    'storage.s3_multipart_uploads'::regclass,
    'storage.s3_multipart_uploads_parts'::regclass)
order by ns.nspname,rel.relname,c.conname`)
	if err != nil {
		return fmt.Errorf("list legacy bucket constraints: %w", err)
	}
	var constraints []legacyBucketConstraint
	for rows.Next() {
		var constraint legacyBucketConstraint
		if err := rows.Scan(&constraint.schema, &constraint.relation, &constraint.name, &constraint.definition); err != nil {
			rows.Close()
			return fmt.Errorf("scan legacy bucket constraint: %w", err)
		}
		constraint.definition = strings.Replace(constraint.definition, " ON DELETE CASCADE", "", 1)
		constraints = append(constraints, constraint)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("list legacy bucket constraints: %w", err)
	}
	rows.Close()

	for _, constraint := range constraints {
		relation := pgx.Identifier{constraint.schema, constraint.relation}.Sanitize()
		stagedName := "_go_storage_noaction_" + constraint.name
		if len(stagedName) > 63 {
			stagedName = stagedName[:63]
		}
		var stagedExists bool
		var stagedDeleteAction string
		err := conn.QueryRow(ctx, `
select true,c.confdeltype::text
from pg_constraint c
where c.conrelid=to_regclass($1) and c.conname=$2`,
			constraint.schema+"."+constraint.relation, stagedName).Scan(&stagedExists, &stagedDeleteAction)
		if err != nil && err != pgx.ErrNoRows {
			return fmt.Errorf("inspect staged bucket constraint %s.%s: %w", relation, stagedName, err)
		}
		if err == pgx.ErrNoRows {
			stagedExists = false
		}
		if stagedExists && stagedDeleteAction != "a" {
			return fmt.Errorf("staged bucket constraint %s.%s has unexpected delete action", relation, stagedName)
		}
		if !stagedExists {
			statement := fmt.Sprintf("alter table %s add constraint %s %s not valid",
				relation, pgx.Identifier{stagedName}.Sanitize(), constraint.definition)
			if err := execBucketConstraintMigrationPhase(ctx, conn, statement); err != nil {
				return fmt.Errorf("stage NO ACTION constraint for %s.%s: %w", relation, constraint.name, err)
			}
		}

		validate := fmt.Sprintf("alter table %s validate constraint %s", relation, pgx.Identifier{stagedName}.Sanitize())
		if err := execBucketConstraintMigrationPhase(ctx, conn, validate); err != nil {
			return fmt.Errorf("validate NO ACTION constraint for %s.%s: %w", relation, constraint.name, err)
		}

		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin bucket constraint swap for %s.%s: %w", relation, constraint.name, err)
		}
		if _, err = tx.Exec(ctx, `set local lock_timeout='5s'`); err == nil {
			_, err = tx.Exec(ctx, fmt.Sprintf("alter table %s drop constraint %s",
				relation, pgx.Identifier{constraint.name}.Sanitize()))
		}
		if err == nil {
			_, err = tx.Exec(ctx, fmt.Sprintf("alter table %s rename constraint %s to %s",
				relation, pgx.Identifier{stagedName}.Sanitize(), pgx.Identifier{constraint.name}.Sanitize()))
		}
		if err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("swap NO ACTION constraint for %s.%s: %w", relation, constraint.name, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit bucket constraint swap for %s.%s: %w", relation, constraint.name, err)
		}
	}
	return nil
}

func execBucketConstraintMigrationPhase(ctx context.Context, conn *pgx.Conn, statement string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `set local lock_timeout='5s'`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, statement); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// ensureObjectsBucketNameIndex installs the bytewise keyset index used by S3
// listings outside Bootstrap's large transaction. CONCURRENTLY keeps normal
// object reads and writes available. The session advisory lock serializes
// multiple API/worker replicas and closing the dedicated connection always
// releases it, including on cancellation.
func (p *Pool) ensureObjectsBucketNameIndex(ctx context.Context) error {
	pooled, err := p.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire S3 listing index connection: %w", err)
	}
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if err := acquireMigrationAdvisoryLock(ctx, conn, "go-storage:objects-bucket-name-c-index"); err != nil {
		return fmt.Errorf("lock S3 listing index migration: %w", err)
	}

	var valid, ready bool
	var definition string
	err = conn.QueryRow(ctx, `
select i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid)
from pg_index i
join pg_class c on c.oid=i.indexrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage' and c.relname='idx_objects_bucket_id_name'`).Scan(&valid, &ready, &definition)
	if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("inspect S3 listing index: %w", err)
	}
	if err == nil && valid && ready {
		if !strings.Contains(definition, ` ON storage.objects USING btree (bucket_id, name COLLATE "C")`) {
			return fmt.Errorf("storage.idx_objects_bucket_id_name has an incompatible definition: %s", definition)
		}
		return nil
	}
	if err == nil {
		// A cancelled CREATE INDEX CONCURRENTLY leaves an invalid catalog entry
		// that makes IF NOT EXISTS a permanent no-op. Remove only this known
		// invalid index while holding the migration lock, then retry creation.
		if _, err := conn.Exec(ctx, `drop index concurrently if exists storage.idx_objects_bucket_id_name`); err != nil {
			return fmt.Errorf("drop invalid S3 listing index: %w", err)
		}
	}
	var createErr error
	for attempt := 0; attempt < 2; attempt++ {
		if _, createErr = conn.Exec(ctx, `create index concurrently if not exists idx_objects_bucket_id_name on storage.objects (bucket_id, (name collate "C"))`); createErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("create S3 listing index concurrently: %w", createErr)
		}
		var retryValid bool
		inspectErr := conn.QueryRow(ctx, `
select i.indisvalid
from pg_index i
where i.indexrelid=to_regclass('storage.idx_objects_bucket_id_name')`).Scan(&retryValid)
		if inspectErr == pgx.ErrNoRows || retryValid || inspectErr != nil {
			return fmt.Errorf("create S3 listing index concurrently: %w", createErr)
		}
		if _, dropErr := conn.Exec(ctx, `drop index concurrently if exists storage.idx_objects_bucket_id_name`); dropErr != nil {
			return fmt.Errorf("create S3 listing index concurrently: %v (drop invalid retry state: %w)", createErr, dropErr)
		}
	}
	return fmt.Errorf("create S3 listing index concurrently after retry: %w", createErr)
}

// ensureTUSRetentionIndex keeps both completed and unfinished upload retention
// scans bounded. Older schemas only indexed unfinished uploads, which made
// completed TUS bookkeeping accumulate forever and eventually block bucket
// deletion. Install the broader index outside Bootstrap's transaction so an
// existing production table remains writable while it is built.
func (p *Pool) ensureTUSRetentionIndex(ctx context.Context) error {
	pooled, err := p.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire TUS retention index connection: %w", err)
	}
	conn := pooled.Hijack()
	defer func() { _ = conn.Close(context.Background()) }()
	if err := acquireMigrationAdvisoryLock(ctx, conn, "go-storage:tus-retention-index"); err != nil {
		return fmt.Errorf("lock TUS retention index migration: %w", err)
	}

	var valid, ready bool
	var definition string
	err = conn.QueryRow(ctx, `
select i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid)
from pg_index i
join pg_class c on c.oid=i.indexrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage' and c.relname='idx_tus_uploads_expires_at_id'`).Scan(&valid, &ready, &definition)
	if err != nil && err != pgx.ErrNoRows {
		return fmt.Errorf("inspect TUS retention index: %w", err)
	}
	if err == nil && valid && ready {
		if !strings.Contains(definition, ` ON storage.tus_uploads USING btree (expires_at, id)`) {
			return fmt.Errorf("storage.idx_tus_uploads_expires_at_id has an incompatible definition: %s", definition)
		}
		return nil
	}
	if err == nil {
		if _, err := conn.Exec(ctx, `drop index concurrently if exists storage.idx_tus_uploads_expires_at_id`); err != nil {
			return fmt.Errorf("drop invalid TUS retention index: %w", err)
		}
	}
	var createErr error
	for attempt := 0; attempt < 2; attempt++ {
		if _, createErr = conn.Exec(ctx, `create index concurrently if not exists idx_tus_uploads_expires_at_id on storage.tus_uploads (expires_at,id)`); createErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("create TUS retention index concurrently: %w", createErr)
		}
		var retryValid bool
		inspectErr := conn.QueryRow(ctx, `
select i.indisvalid
from pg_index i
where i.indexrelid=to_regclass('storage.idx_tus_uploads_expires_at_id')`).Scan(&retryValid)
		if inspectErr == pgx.ErrNoRows || retryValid || inspectErr != nil {
			return fmt.Errorf("create TUS retention index concurrently: %w", createErr)
		}
		if _, dropErr := conn.Exec(ctx, `drop index concurrently if exists storage.idx_tus_uploads_expires_at_id`); dropErr != nil {
			return fmt.Errorf("create TUS retention index concurrently: %v (drop invalid retry state: %w)", createErr, dropErr)
		}
	}
	return fmt.Errorf("create TUS retention index concurrently after retry: %w", createErr)
}

func acquireMigrationAdvisoryLock(ctx context.Context, conn *pgx.Conn, name string) error {
	const retryInterval = 50 * time.Millisecond
	for {
		var acquired bool
		if err := conn.QueryRow(ctx, `select pg_try_advisory_lock(hashtextextended($1,0))`, name).Scan(&acquired); err != nil {
			return err
		}
		if acquired {
			return nil
		}
		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}
