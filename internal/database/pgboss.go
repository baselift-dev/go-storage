package database

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// bootstrapPgBoss installs the current schema shape used by Supabase's
// pg-boss fork (schema v25). Queue partitions are created lazily by
// pgboss_v10.create_queue, exactly as the upstream library does.
func (p *Pool) bootstrapPgBoss(ctx context.Context, legacyGoSourceVersion string) error {
	return p.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:bootstrap',0))`); err != nil {
			return fmt.Errorf("lock pgboss bootstrap: %w", err)
		}
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:pgboss-create-queue',0))`); err != nil {
			return fmt.Errorf("lock pgboss queue creation: %w", err)
		}
		// The preflight performed by the enclosing Storage migration is useful for
		// rejecting an unsafe queue before recording an attempt, but it is not an
		// execution fence. Re-read ownership, ACLs, marker and the complete dynamic
		// partition shape after taking the same lock that protects the DDL below.
		// BootstrapQueue also reaches this check, so a dedicated queue database has
		// no check/use window either.
		if err := p.validateQueueBootstrapSourceWith(ctx, tx, legacyGoSourceVersion); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
create schema if not exists pgboss_v10;
do $$ begin
  create type pgboss_v10.job_state as enum ('created','retry','active','completed','cancelled','failed');
exception when duplicate_object then null;
end $$;
create table if not exists pgboss_v10.version (
  version integer primary key,
  maintained_on timestamptz,
  cron_on timestamptz,
  monitored_on timestamptz
);
create table if not exists pgboss_v10.queue (
  name text primary key,
  policy text,
  retry_limit integer,
  retry_delay integer,
  retry_backoff boolean,
  expire_seconds integer,
  retention_minutes integer,
  dead_letter text references pgboss_v10.queue(name),
  partition_name text,
  created_on timestamptz not null default now(),
  updated_on timestamptz not null default now()
);
create table if not exists pgboss_v10.schedule (
  name text primary key references pgboss_v10.queue(name) on delete cascade,
  cron text not null,
  timezone text,
  data jsonb,
  options jsonb,
  created_on timestamptz not null default now(),
  updated_on timestamptz not null default now()
);
create table if not exists pgboss_v10.subscription (
  event text not null,
  name text not null references pgboss_v10.queue(name) on delete cascade,
  created_on timestamptz not null default now(),
  updated_on timestamptz not null default now(),
  primary key(event,name)
);
create table if not exists pgboss_v10.job (
  id uuid not null default gen_random_uuid(),
  name text not null,
  priority integer not null default 0,
  data jsonb,
  state pgboss_v10.job_state not null default 'created',
  retry_limit integer not null default 2,
  retry_count integer not null default 0,
  retry_delay integer not null default 0,
  retry_backoff boolean not null default false,
  start_after timestamptz not null default now(),
  started_on timestamptz,
  singleton_key text,
  singleton_on timestamp without time zone,
  expire_in interval not null default interval '15 minutes',
  created_on timestamptz not null default now(),
  completed_on timestamptz,
  keep_until timestamptz not null default now() + interval '14 days',
  output jsonb,
  dead_letter text,
  policy text,
  primary key(name,id)
) partition by list(name);
create table if not exists pgboss_v10.archive (
  id uuid not null,
  name text not null,
  priority integer not null,
  data jsonb,
  state pgboss_v10.job_state not null,
  retry_limit integer not null,
  retry_count integer not null,
  retry_delay integer not null,
  retry_backoff boolean not null,
  start_after timestamptz not null,
  started_on timestamptz,
  singleton_key text,
  singleton_on timestamp without time zone,
  expire_in interval not null,
  created_on timestamptz not null,
  completed_on timestamptz,
  keep_until timestamptz not null,
  output jsonb,
  dead_letter text,
  policy text,
  archived_on timestamptz not null default now(),
  primary key(name,id)
);
create index if not exists archive_i1 on pgboss_v10.archive(archived_on);
create or replace function pgboss_v10.archive_exactly_once_job()
returns trigger as $$
begin
  if new.policy = 'exactly_once' and new.state in ('completed','failed','cancelled') then
    insert into pgboss_v10.archive (
      id,name,priority,data,state,retry_limit,retry_count,retry_delay,retry_backoff,
      start_after,started_on,singleton_key,singleton_on,expire_in,created_on,completed_on,
      keep_until,output,dead_letter,policy
    ) values (
      new.id,new.name,new.priority,new.data,new.state,new.retry_limit,new.retry_count,
      new.retry_delay,new.retry_backoff,new.start_after,new.started_on,new.singleton_key,
      new.singleton_on,new.expire_in,new.created_on,new.completed_on,
      new.keep_until + interval '30 days',new.output,new.dead_letter,new.policy
    ) on conflict do nothing;
    delete from pgboss_v10.job where id=new.id;
  end if;
  return new;
end;
$$ language plpgsql;
create or replace function pgboss_v10.create_queue(queue_name text, options json)
returns void as $$
declare
  table_name varchar := 'j' || encode(sha224(queue_name::bytea), 'hex');
  queue_created_on timestamptz;
begin
  -- create_queue performs DDL against the shared partitioned job table. Two
  -- callers that add foreign keys to different new partitions concurrently
  -- can each hold a weaker parent-table lock and deadlock while upgrading it.
  -- Put the serialization inside the database function so Go, native pg-boss
  -- clients and independently scaled API/worker processes all cooperate.
  perform pg_advisory_xact_lock(hashtextextended('go-storage:pgboss-create-queue',0));
  with q as (
    insert into pgboss_v10.queue(name,policy,retry_limit,retry_delay,retry_backoff,expire_seconds,retention_minutes,dead_letter,partition_name)
    values(queue_name,options->>'policy',(options->>'retryLimit')::int,(options->>'retryDelay')::int,(options->>'retryBackoff')::bool,(options->>'expireInSeconds')::int,(options->>'retentionMinutes')::int,options->>'deadLetter',table_name)
    on conflict do nothing returning created_on
  ) select created_on into queue_created_on from q;
  if queue_created_on is null then return; end if;
  execute format('create table pgboss_v10.%I (like pgboss_v10.job including defaults)', table_name);
  execute format('alter table pgboss_v10.%1$I add primary key (name,id)', table_name);
  execute format('alter table pgboss_v10.%1$I add constraint q_fkey foreign key (name) references pgboss_v10.queue(name) on delete restrict deferrable initially deferred', table_name);
  execute format('alter table pgboss_v10.%1$I add constraint dlq_fkey foreign key (dead_letter) references pgboss_v10.queue(name) on delete restrict deferrable initially deferred', table_name);
  execute format('create unique index %1$s_i1 on pgboss_v10.%1$I (name,coalesce(singleton_key, '''')) where state = ''created'' and policy = ''short''', table_name);
  execute format('create unique index %1$s_i2 on pgboss_v10.%1$I (name,coalesce(singleton_key, '''')) where state = ''active'' and policy = ''singleton''', table_name);
  execute format('create unique index %1$s_i3 on pgboss_v10.%1$I (name,state,coalesce(singleton_key, '''')) where state <= ''active'' and policy = ''stately''', table_name);
  execute format('create unique index %1$s_i6 on pgboss_v10.%1$I (name,coalesce(singleton_key, '''')) where state <= ''active'' and policy = ''exactly_once''', table_name);
  execute format('create unique index %1$s_i4 on pgboss_v10.%1$I (name,singleton_on,coalesce(singleton_key, '''')) where state <> ''cancelled'' and singleton_on is not null', table_name);
  execute format('create index %1$s_i5 on pgboss_v10.%1$I (name,start_after) include (priority,created_on,id) where state < ''active''', table_name);
  execute format('alter table pgboss_v10.%I add constraint cjc check (name=%L)', table_name, queue_name);
  execute format('alter table pgboss_v10.job attach partition pgboss_v10.%I for values in (%L)', table_name, queue_name);
  if options->>'policy' = 'exactly_once' then
    execute format('create trigger archive_exactly_once_trigger_insert after insert on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()', table_name);
    execute format('create trigger archive_exactly_once_trigger_update after update on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()', table_name);
  end if;
end;
$$ language plpgsql;
create or replace function pgboss_v10.delete_queue(queue_name text)
returns void as $$
declare table_name varchar;
begin
  with deleted as (delete from pgboss_v10.queue where name=queue_name returning partition_name)
  select partition_name into table_name from deleted;
  execute format('drop table if exists pgboss_v10.%I', table_name);
end;
$$ language plpgsql;
do $repair_exactly_once$
declare partition_name text;
begin
  for partition_name in
    select q.partition_name from pgboss_v10.queue q
    where q.policy='exactly_once' and nullif(q.partition_name,'') is not null
  loop
    if to_regclass(format('pgboss_v10.%I',partition_name)) is null then
      raise exception 'pg-boss exactly_once partition % is missing', partition_name;
    end if;
    execute format('drop index if exists pgboss_v10.%I',partition_name||'_i6');
    execute format('create unique index %I on pgboss_v10.%I (name,coalesce(singleton_key, '''')) where state <= ''active'' and policy = ''exactly_once''',partition_name||'_i6',partition_name);
    if not exists(select 1 from pg_trigger where tgrelid=to_regclass(format('pgboss_v10.%I',partition_name)) and tgname='archive_exactly_once_trigger_insert' and not tgisinternal) then
      execute format('create trigger archive_exactly_once_trigger_insert after insert on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()',partition_name);
    end if;
    if not exists(select 1 from pg_trigger where tgrelid=to_regclass(format('pgboss_v10.%I',partition_name)) and tgname='archive_exactly_once_trigger_update' and not tgisinternal) then
      execute format('create trigger archive_exactly_once_trigger_update after update on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()',partition_name);
    end if;
  end loop;
end
$repair_exactly_once$;
create table if not exists pgboss_v10.go_storage_queue_identity (
  singleton boolean primary key default true check(singleton),
  version text not null
);
insert into pgboss_v10.go_storage_queue_identity(singleton,version)
values(true,'`+CurrentBootstrapVersion+`')
on conflict(singleton) do update set version=excluded.version;
revoke all privileges on schema pgboss_v10 from public;
revoke all privileges on all tables in schema pgboss_v10 from public;
revoke all privileges on all sequences in schema pgboss_v10 from public;
revoke all privileges on all functions in schema pgboss_v10 from public;
do $roles$
declare role_name text;
begin
  foreach role_name in array array['anon','authenticated','service_role'] loop
    if exists(select 1 from pg_roles where rolname=role_name) then
      execute format('revoke all privileges on schema pgboss_v10 from %I',role_name);
      execute format('revoke all privileges on all tables in schema pgboss_v10 from %I',role_name);
      execute format('revoke all privileges on all sequences in schema pgboss_v10 from %I',role_name);
      execute format('revoke all privileges on all functions in schema pgboss_v10 from %I',role_name);
    end if;
  end loop;
end
$roles$;
insert into pgboss_v10.version(version) values (25) on conflict(version) do nothing;
`)
		if err != nil {
			return fmt.Errorf("bootstrap pgboss v10 schema: %w", err)
		}
		if err := verifyQueueSchemaSafety(ctx, tx); err != nil {
			return err
		}
		shapeCurrent, err := queueV25ShapeCurrent(ctx, tx, false)
		if err != nil {
			return err
		}
		if !shapeCurrent {
			return unsafeMigrationSourceError("pg-boss v25 core or dynamic partition shape is incompatible after bootstrap")
		}
		return nil
	})
}

func (p *Pool) validateQueueBootstrapSource(ctx context.Context, legacyGoSourceVersion string) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("queue database is not configured")
	}
	return p.validateQueueBootstrapSourceWith(ctx, p.pool, legacyGoSourceVersion)
}

func (p *Pool) validateQueueBootstrapSourceWith(ctx context.Context, query queueSafetyQuerier, legacyGoSourceVersion string) error {
	safety, err := inspectQueueSchemaSafety(ctx, query)
	if err != nil {
		return err
	}
	if !safety.namespaceExists {
		return nil
	}
	upgradingPrevious := legacyGoSourceVersion == "" || legacyGoSourceVersion == previousBootstrapVersion
	if !safety.ownerSafe || safety.unsafeSchemaACL || safety.unsafeObjectOwners || safety.unsafeObjectACL ||
		safety.owner == "anon" || safety.owner == "authenticated" || safety.owner == "service_role" {
		return unsafeMigrationSourceError("refusing unsafe pg-boss schema ownership or privileges")
	}
	if !safety.markerExists {
		return unsafeMigrationSourceError("refusing to take over an unowned pgboss_v10 schema")
	}
	switch safety.markerVersion {
	case CurrentBootstrapVersion:
		if safety.unsafeRoutineACL {
			return unsafeMigrationSourceError("refusing unsafe pg-boss routine privileges")
		}
		shapeCurrent, err := queueV25ShapeCurrent(ctx, query, false)
		if err != nil {
			return err
		}
		if !shapeCurrent {
			return unsafeMigrationSourceError("refusing incompatible or foreign pgboss_v10 schema")
		}
		return nil
	case previousBootstrapVersion:
		// v10 already has the hardened v25 queue shape: private routine ACLs,
		// exactly-once archive triggers, and the ownership marker. Admit only that
		// exact state. The former early-v9 repair allowance must not be inherited
		// merely because the supported previous marker advanced to v10.
		if !upgradingPrevious {
			return unsafeMigrationSourceError("pg-boss ownership marker version %q does not match the Storage upgrade source", safety.markerVersion)
		}
		if safety.unsafeRoutineACL {
			return unsafeMigrationSourceError("refusing unsafe pg-boss routine privileges")
		}
		previousShape, err := queueV25ShapeCurrent(ctx, query, false)
		if err != nil {
			return err
		}
		if !previousShape {
			return unsafeMigrationSourceError("refusing incompatible or foreign pgboss_v10 schema")
		}
		return nil
	default:
		return unsafeMigrationSourceError("pg-boss ownership marker version %q is unsupported", safety.markerVersion)
	}
}

type queueSchemaSafety struct {
	namespaceExists      bool
	markerExists         bool
	markerVersion        string
	owner                string
	unsafeSchemaACL      bool
	ownerSafe            bool
	unsafeObjectOwners   bool
	unsafeObjectACL      bool
	unsafeRoutineACL     bool
	legacyRoutineACLOnly bool
}

type queueSafetyQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func inspectQueueSchemaSafety(ctx context.Context, query queueSafetyQuerier) (queueSchemaSafety, error) {
	var safety queueSchemaSafety
	if err := query.QueryRow(ctx, `select
  to_regnamespace('pgboss_v10') is not null,
  to_regclass('pgboss_v10.go_storage_queue_identity') is not null,
  coalesce((select pg_get_userbyid(nspowner) from pg_namespace where nspname='pgboss_v10'),''),
	  coalesce((select
	    exists(
	      select 1 from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
	      where acl.privilege_type in ('CREATE','USAGE')
	        and acl.grantee not in (n.nspowner,(select datdba from pg_database where datname=current_database()))
	    ) or exists(
	      select 1 from pg_roles r
	      where not r.rolsuper
	        and r.rolname !~ '^pg_'
	        and r.oid<>(select datdba from pg_database where datname=current_database())
	        and (has_schema_privilege(r.oid,n.oid,'CREATE') or has_schema_privilege(r.oid,n.oid,'USAGE'))
	    )
	  from pg_namespace n where n.nspname='pgboss_v10'),false),
	  coalesce((select nspowner=(select datdba from pg_database where datname=current_database())
	    from pg_namespace where nspname='pgboss_v10'),false),
	  exists(
	    select 1 from pg_class c join pg_namespace n on n.oid=c.relnamespace
	    where n.nspname='pgboss_v10' and c.relkind in ('r','p','v','m','S','f')
	      and c.relowner<>(select datdba from pg_database where datname=current_database())
	  ) or exists(
	    select 1 from pg_proc p join pg_namespace n on n.oid=p.pronamespace
	    where n.nspname='pgboss_v10'
	      and p.proowner<>(select datdba from pg_database where datname=current_database())
	  ) or exists(
	    select 1 from pg_type t join pg_namespace n on n.oid=t.typnamespace
	    where n.nspname='pgboss_v10' and t.typtype in ('e','d')
	      and t.typowner<>(select datdba from pg_database where datname=current_database())
	  ),
	  exists(
	    select 1 from pg_class c
	    join pg_namespace n on n.oid=c.relnamespace
	    cross join lateral aclexplode(coalesce(c.relacl,acldefault(
	      (case when c.relkind='S' then 'S' else 'r' end)::"char",c.relowner
	    ))) acl
	    where n.nspname='pgboss_v10' and c.relkind in ('r','p','v','m','S','f')
	      and acl.grantee<>c.relowner
	  ),
	  exists(
	    select 1 from pg_proc p
	    join pg_namespace n on n.oid=p.pronamespace
	    cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
	    where n.nspname='pgboss_v10' and acl.grantee<>p.proowner
	  ),
	  coalesce((select count(*)=2 from pg_proc p
	    join pg_namespace n on n.oid=p.pronamespace
	    where n.nspname='pgboss_v10'),false)
	  and to_regprocedure('pgboss_v10.create_queue(text,json)') is not null
	  and to_regprocedure('pgboss_v10.delete_queue(text)') is not null
	  and coalesce((select count(*)=2 from pg_proc p
	    join pg_namespace n on n.oid=p.pronamespace
	    cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
	    where n.nspname='pgboss_v10' and acl.grantee<>p.proowner),false)
	  and not exists(
	    select 1 from pg_proc p
	    join pg_namespace n on n.oid=p.pronamespace
	    cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
	    where n.nspname='pgboss_v10'
	      and acl.grantee<>p.proowner
	      and not (acl.grantee=0 and acl.privilege_type='EXECUTE' and not acl.is_grantable)
	  )`).Scan(
		&safety.namespaceExists, &safety.markerExists, &safety.owner, &safety.unsafeSchemaACL,
		&safety.ownerSafe, &safety.unsafeObjectOwners, &safety.unsafeObjectACL,
		&safety.unsafeRoutineACL, &safety.legacyRoutineACLOnly,
	); err != nil {
		return queueSchemaSafety{}, fmt.Errorf("inspect pg-boss bootstrap source: %w", err)
	}
	if safety.markerExists {
		if err := query.QueryRow(ctx, `select coalesce((
  select version from pgboss_v10.go_storage_queue_identity where singleton=true
),'')`).Scan(&safety.markerVersion); err != nil {
			return queueSchemaSafety{}, fmt.Errorf("inspect pg-boss ownership marker: %w", err)
		}
	}
	return safety, nil
}

// queueV25ShapeCurrent binds current readiness to a known catalog generation.
// Dynamic j<sha224> partitions are excluded from the core digest; the
// exactly-once trigger and uniqueness fence on every such partition are
// checked structurally below.
func (p *Pool) queueV25ShapeCurrent(ctx context.Context, earlyV9 bool) (bool, error) {
	return queueV25ShapeCurrent(ctx, p.pool, earlyV9)
}

func queueV25ShapeCurrent(ctx context.Context, query queueSafetyQuerier, earlyV9 bool) (bool, error) {
	var corePresent bool
	if err := query.QueryRow(ctx, `select
  coalesce((select relkind='r' from pg_class where oid=to_regclass('pgboss_v10.version')),false) and
  coalesce((select relkind='r' from pg_class where oid=to_regclass('pgboss_v10.queue')),false) and
  coalesce((select relkind='r' from pg_class where oid=to_regclass('pgboss_v10.schedule')),false) and
  coalesce((select relkind='r' from pg_class where oid=to_regclass('pgboss_v10.subscription')),false) and
  coalesce((select relkind='p' from pg_class where oid=to_regclass('pgboss_v10.job')),false) and
  coalesce((select relkind='r' from pg_class where oid=to_regclass('pgboss_v10.archive')),false) and
  to_regprocedure('pgboss_v10.create_queue(text,json)') is not null and
  to_regprocedure('pgboss_v10.delete_queue(text)') is not null and
  to_regtype('pgboss_v10.job_state') is not null`).Scan(&corePresent); err != nil {
		return false, fmt.Errorf("inspect pg-boss v25 core relations: %w", err)
	}
	if !corePresent {
		return false, nil
	}
	var shapeCurrent bool
	if err := query.QueryRow(ctx, `with
core(name) as (values ('version'),('queue'),('schedule'),('subscription'),('job'),('archive')),
column_shape as (
  select md5(string_agg(
    c.relname||'|'||c.relkind::text||'|'||a.attnum::text||'|'||a.attname||'|'||
    format_type(a.atttypid,a.atttypmod)||'|'||a.attnotnull::text||'|'||
    coalesce(pg_get_expr(d.adbin,d.adrelid),''), E'\n' order by c.relname,a.attnum
  )) as digest
  from core k
  join pg_class c on c.relname=k.name
  join pg_namespace n on n.oid=c.relnamespace and n.nspname='pgboss_v10'
  join pg_attribute a on a.attrelid=c.oid and a.attnum>0 and not a.attisdropped
  left join pg_attrdef d on d.adrelid=a.attrelid and d.adnum=a.attnum
), constraint_shape as (
  select md5(string_agg(
    c.relname||'|'||x.conname||'|'||pg_get_constraintdef(x.oid,true),
    E'\n' order by c.relname,x.conname
  )) as digest
  from core k
  join pg_class c on c.relname=k.name
  join pg_namespace n on n.oid=c.relnamespace and n.nspname='pgboss_v10'
  join pg_constraint x on x.conrelid=c.oid
), current_routines(signature,language_name,volatility,result_type,source_digest) as (values
  ('pgboss_v10.archive_exactly_once_job()','plpgsql','v','trigger','b8412dd4e802003748eec8e4a069b950'),
  ('pgboss_v10.create_queue(text,json)','plpgsql','v','void','907cd295438a405ab884b1243d9af810'),
  ('pgboss_v10.delete_queue(text)','plpgsql','v','void','c79ce25bc91834cae967780c25ceeef2')
), early_v9_routines(signature,language_name,volatility,result_type,source_digest) as (values
	  ('pgboss_v10.create_queue(text,json)','plpgsql','v','void','b6803266e7ac8e0ff1fcded8d3aef4df'),
	  ('pgboss_v10.delete_queue(text)','plpgsql','v','void','c79ce25bc91834cae967780c25ceeef2')
), routine_state as (
  select
	(select count(*)=3 from pg_proc p join pg_namespace n on n.oid=p.pronamespace where n.nspname='pgboss_v10') and not exists(
      select 1 from current_routines r
      left join pg_proc p on p.oid=to_regprocedure(r.signature)
      left join pg_language l on l.oid=p.prolang
      where p.oid is null or p.prokind<>'f' or p.provolatile::text<>r.volatility or p.prosecdef or
        l.lanname<>r.language_name or pg_get_function_result(p.oid)<>r.result_type or
        md5(regexp_replace(btrim(p.prosrc), E'\\s+', ' ', 'g'))<>r.source_digest
    ) as current_ok,
	(select count(*)=2 from pg_proc p join pg_namespace n on n.oid=p.pronamespace where n.nspname='pgboss_v10') and not exists(
      select 1 from early_v9_routines r
      left join pg_proc p on p.oid=to_regprocedure(r.signature)
      left join pg_language l on l.oid=p.prolang
      where p.oid is null or p.prokind<>'f' or p.provolatile::text<>r.volatility or p.prosecdef or
        l.lanname<>r.language_name or pg_get_function_result(p.oid)<>r.result_type or
        md5(regexp_replace(btrim(p.prosrc), E'\\s+', ' ', 'g'))<>r.source_digest
	) as early_v9_ok
)
select
  coalesce((select digest='f521840205c35e4bc7a3211d0085eac9' from column_shape),false) and
  coalesce((select digest='c48f77d5be3716e9f95d8f348a807925' from constraint_shape),false) and
  coalesce((select array_agg(e.enumlabel::text order by e.enumsortorder)=
    array['created','retry','active','completed','cancelled','failed']::text[]
    from pg_enum e where e.enumtypid=to_regtype('pgboss_v10.job_state')),false) and
  coalesce((select count(*)=1 and min(version)=25 and max(version)=25 from pgboss_v10.version),false) and
	(select (not $1 and current_ok) or ($1 and early_v9_ok) from routine_state) and
  not exists(
    select 1
    from core k
    join pg_class c on c.relname=k.name
    join pg_namespace n on n.oid=c.relnamespace and n.nspname='pgboss_v10'
    join pg_trigger t on t.tgrelid=c.oid
    where not t.tgisinternal
  ) and
  (
	($1 and not exists(
	  select 1 from pgboss_v10.queue q
	  join pg_trigger t on t.tgrelid=to_regclass(format('pgboss_v10.%I',q.partition_name))
	  where not t.tgisinternal
	)) or (not $1 and not exists(
      select 1 from pgboss_v10.queue q
      where q.policy='exactly_once' and (
        to_regclass(format('pgboss_v10.%I',q.partition_name)) is null or
        not exists(select 1 from pg_trigger t where t.tgrelid=to_regclass(format('pgboss_v10.%I',q.partition_name)) and t.tgname='archive_exactly_once_trigger_insert' and not t.tgisinternal and t.tgenabled in ('O','A') and t.tgtype=5 and t.tgfoid=to_regprocedure('pgboss_v10.archive_exactly_once_job()')) or
        not exists(select 1 from pg_trigger t where t.tgrelid=to_regclass(format('pgboss_v10.%I',q.partition_name)) and t.tgname='archive_exactly_once_trigger_update' and not t.tgisinternal and t.tgenabled in ('O','A') and t.tgtype=17 and t.tgfoid=to_regprocedure('pgboss_v10.archive_exactly_once_job()') and cardinality(t.tgattr)=0) or
        not coalesce((
          select i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and
                 i.indnkeyatts=2 and i.indnatts=2 and am.amname='btree' and
                 i.indrelid=to_regclass(format('pgboss_v10.%I',q.partition_name)) and
                 pg_get_indexdef(i.indexrelid,1,true)='name' and
                 pg_get_indexdef(i.indexrelid,2,true)='COALESCE(singleton_key, ''''::text)' and
                 pg_get_expr(i.indpred,i.indrelid,true)=
                   'state <= ''active''::pgboss_v10.job_state AND policy = ''exactly_once''::text'
          from pg_index i
          join pg_class index_class on index_class.oid=i.indexrelid
          join pg_am am on am.oid=index_class.relam
          where i.indexrelid=to_regclass(format('pgboss_v10.%I',q.partition_name||'_i6'))
        ),false)
      )
	))
	)`, earlyV9).Scan(&shapeCurrent); err != nil {
		return false, fmt.Errorf("inspect pg-boss v25 core shape: %w", err)
	}
	if !shapeCurrent || earlyV9 {
		return shapeCurrent, nil
	}

	// The parent relation digest cannot describe lazily-created queue
	// partitions. Treat each partition as managed schema too: bind its name and
	// LIST bound to the queue row, require the three foreign/check constraints
	// plus inherited primary key, all six pg-boss indexes with their exact
	// predicates/include columns, and only the two archive triggers for an
	// exactly-once queue. An orphan attached partition is equally incompatible.
	var partitionsCurrent bool
	if err := query.QueryRow(ctx, `with partitions as (
  select q.*,
         to_regclass(format('pgboss_v10.%I',q.partition_name)) as partition_oid
  from pgboss_v10.queue q
)
select
  (select count(*) from pg_inherits where inhparent='pgboss_v10.job'::regclass)=
    (select count(*) from partitions) and
  not exists (
    select 1
    from partitions p
    where p.partition_name is null or p.partition_name='' or
      p.partition_name <> 'j'||encode(sha224(p.name::bytea),'hex') or
      not coalesce((
        select c.relkind='r' and c.relispartition and
               pg_get_expr(c.relpartbound,c.oid,true)=format('FOR VALUES IN (%L)',p.name) and
               exists(select 1 from pg_inherits i where i.inhrelid=c.oid and i.inhparent='pgboss_v10.job'::regclass)
        from pg_class c where c.oid=p.partition_oid
      ),false) or
      not coalesce((
        select count(*)=4 and
          count(*) filter(where con.conname=p.partition_name||'_pkey' and pg_get_constraintdef(con.oid,true)='PRIMARY KEY (name, id)')=1 and
          count(*) filter(where con.conname='q_fkey' and pg_get_constraintdef(con.oid,true)='FOREIGN KEY (name) REFERENCES pgboss_v10.queue(name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED')=1 and
          count(*) filter(where con.conname='dlq_fkey' and pg_get_constraintdef(con.oid,true)='FOREIGN KEY (dead_letter) REFERENCES pgboss_v10.queue(name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED')=1 and
          count(*) filter(where con.conname='cjc' and pg_get_constraintdef(con.oid,true)=format('CHECK (name = %L::text)',p.name))=1
        from pg_constraint con where con.conrelid=p.partition_oid
      ),false) or
      not coalesce((
        select count(*)=7 and
          count(*) filter(where idx.relname=p.partition_name||'_i1' and i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and i.indnkeyatts=2 and i.indnatts=2 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='COALESCE(singleton_key, ''''::text)' and pg_get_expr(i.indpred,i.indrelid,true)='state = ''created''::pgboss_v10.job_state AND policy = ''short''::text')=1 and
          count(*) filter(where idx.relname=p.partition_name||'_i2' and i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and i.indnkeyatts=2 and i.indnatts=2 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='COALESCE(singleton_key, ''''::text)' and pg_get_expr(i.indpred,i.indrelid,true)='state = ''active''::pgboss_v10.job_state AND policy = ''singleton''::text')=1 and
          count(*) filter(where idx.relname=p.partition_name||'_i3' and i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and i.indnkeyatts=3 and i.indnatts=3 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='state' and pg_get_indexdef(i.indexrelid,3,true)='COALESCE(singleton_key, ''''::text)' and pg_get_expr(i.indpred,i.indrelid,true)='state <= ''active''::pgboss_v10.job_state AND policy = ''stately''::text')=1 and
          count(*) filter(where idx.relname=p.partition_name||'_i4' and i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and i.indnkeyatts=3 and i.indnatts=3 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='singleton_on' and pg_get_indexdef(i.indexrelid,3,true)='COALESCE(singleton_key, ''''::text)' and pg_get_expr(i.indpred,i.indrelid,true)='state <> ''cancelled''::pgboss_v10.job_state AND singleton_on IS NOT NULL')=1 and
          count(*) filter(where idx.relname=p.partition_name||'_i5' and not i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indisreplident=false and i.indnkeyatts=2 and i.indnatts=5 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='start_after' and pg_get_indexdef(i.indexrelid,3,true)='priority' and pg_get_indexdef(i.indexrelid,4,true)='created_on' and pg_get_indexdef(i.indexrelid,5,true)='id' and pg_get_expr(i.indpred,i.indrelid,true)='state < ''active''::pgboss_v10.job_state')=1 and
          count(*) filter(where idx.relname=p.partition_name||'_i6' and i.indisunique and i.indisvalid and i.indisready and i.indislive and i.indimmediate and i.indnkeyatts=2 and i.indnatts=2 and am.amname='btree' and pg_get_indexdef(i.indexrelid,1,true)='name' and pg_get_indexdef(i.indexrelid,2,true)='COALESCE(singleton_key, ''''::text)' and pg_get_expr(i.indpred,i.indrelid,true)='state <= ''active''::pgboss_v10.job_state AND policy = ''exactly_once''::text')=1
        from pg_index i
        join pg_class idx on idx.oid=i.indexrelid
        join pg_am am on am.oid=idx.relam
        where i.indrelid=p.partition_oid
      ),false) or
      coalesce((select count(*) from pg_trigger t where t.tgrelid=p.partition_oid and not t.tgisinternal),0) <>
        case when p.policy='exactly_once' then 2 else 0 end or
      (p.policy='exactly_once' and (
        not exists(select 1 from pg_trigger t where t.tgrelid=p.partition_oid and t.tgname='archive_exactly_once_trigger_insert' and not t.tgisinternal and t.tgenabled in ('O','A') and t.tgtype=5 and t.tgfoid=to_regprocedure('pgboss_v10.archive_exactly_once_job()') and t.tgqual is null and t.tgnargs=0) or
        not exists(select 1 from pg_trigger t where t.tgrelid=p.partition_oid and t.tgname='archive_exactly_once_trigger_update' and not t.tgisinternal and t.tgenabled in ('O','A') and t.tgtype=17 and t.tgfoid=to_regprocedure('pgboss_v10.archive_exactly_once_job()') and t.tgqual is null and t.tgnargs=0 and cardinality(t.tgattr)=0)
      ))
  )`).Scan(&partitionsCurrent); err != nil {
		return false, fmt.Errorf("inspect pg-boss v25 queue partitions: %w", err)
	}
	return partitionsCurrent, nil
}

func verifyQueueSchemaSafety(ctx context.Context, query queueSafetyQuerier) error {
	safety, err := inspectQueueSchemaSafety(ctx, query)
	if err != nil {
		return err
	}
	if !safety.namespaceExists || !safety.ownerSafe || safety.unsafeSchemaACL || safety.unsafeObjectOwners ||
		safety.unsafeObjectACL || safety.unsafeRoutineACL || safety.owner == "anon" ||
		safety.owner == "authenticated" || safety.owner == "service_role" {
		return unsafeMigrationSourceError("pg-boss schema owner or privileges are unsafe (owner=%q ownerSafe=%t schemaACL=%t objectOwners=%t objectACL=%t routineACL=%t)",
			safety.owner, safety.ownerSafe, safety.unsafeSchemaACL, safety.unsafeObjectOwners, safety.unsafeObjectACL, safety.unsafeRoutineACL)
	}
	return nil
}

// BootstrapQueue installs only the pg-boss schema. It is used when
// PG_QUEUE_CONNECTION_URL points at a database that deliberately does not
// contain Storage metadata/control-plane tables.
func (p *Pool) BootstrapQueue(ctx context.Context) error {
	if p == nil {
		return fmt.Errorf("queue database is not configured")
	}
	return p.bootstrapPgBoss(ctx, "")
}

// RequireQueueReady is the read-only production startup gate for a dedicated
// queue database. Operators can run storage-migrate ahead of API/worker
// rollout, then keep DB_BOOTSTRAP_ON_STARTUP=false on runtime processes.
func (p *Pool) RequireQueueReady(ctx context.Context) error {
	if p == nil {
		return fmt.Errorf("queue database is not configured")
	}
	if err := p.validateQueueBootstrapSource(ctx, ""); err != nil {
		return err
	}
	var jobTable, createQueue bool
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
select to_regclass('pgboss_v10.job') is not null,
       to_regprocedure('pgboss_v10.create_queue(text,json)') is not null`).Scan(&jobTable, &createQueue)
	}); err != nil {
		return fmt.Errorf("check pg-boss schema: %w", err)
	}
	if !jobTable || !createQueue {
		return fmt.Errorf("pg-boss schema is not ready: run storage-migrate with PG_QUEUE_CONNECTION_URL configured")
	}
	var version int
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select coalesce(max(version),0) from pgboss_v10.version`).Scan(&version)
	}); err != nil {
		return fmt.Errorf("check pg-boss version: %w", err)
	}
	if version != 25 {
		return fmt.Errorf("pg-boss schema version is %d, require 25: run storage-migrate", version)
	}
	var identityCurrent bool
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists(
  select 1 from pgboss_v10.go_storage_queue_identity
  where singleton=true and version=$1
)`, CurrentBootstrapVersion).Scan(&identityCurrent)
	}); err != nil {
		return fmt.Errorf("check pg-boss ownership marker: %w", err)
	}
	if !identityCurrent {
		return fmt.Errorf("pg-boss ownership marker is stale: run storage-migrate")
	}
	return p.Super(ctx, func(tx pgx.Tx) error { return verifyQueueSchemaSafety(ctx, tx) })
}
