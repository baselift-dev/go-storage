package database

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
)

const nativeControlPlaneSchema = `
create table if not exists public.tenants (
  id text primary key,
  anon_key text not null,
  database_url text not null,
  jwt_secret text not null,
  service_key text not null,
  file_size_limit bigint not null default 52428800,
  feature_image_transformation boolean not null default false,
  database_pool_url text default null,
  max_connections integer default null,
  jwks jsonb default null,
  cursor_id serial,
  created_at timestamp default current_timestamp,
  migrations_version text default null,
  migrations_status text default null,
  migrations_target_version text default null,
  tracing_mode text not null default 'basic',
  image_transformation_max_resolution integer null,
  feature_s3_protocol boolean not null default true,
  disable_events text[] null,
  feature_purge_cache boolean not null default false,
  database_pool_mode text null,
  feature_iceberg_catalog boolean not null default false,
  feature_iceberg_catalog_max_namespaces integer not null default 10,
  feature_iceberg_catalog_max_tables integer not null default 10,
  feature_iceberg_catalog_max_catalogs integer not null default 2,
  feature_vector_buckets boolean not null default false,
  feature_vector_buckets_max_buckets integer not null default 10,
  feature_vector_buckets_max_indexes integer not null default 5,
  delete_objects_limit integer null
);
alter table public.tenants add column if not exists file_size_limit bigint not null default 52428800;
alter table public.tenants add column if not exists feature_image_transformation boolean not null default false;
alter table public.tenants add column if not exists database_pool_url text default null;
alter table public.tenants add column if not exists max_connections integer default null;
alter table public.tenants add column if not exists jwks jsonb default null;
alter table public.tenants add column if not exists cursor_id serial;
alter table public.tenants add column if not exists created_at timestamp default current_timestamp;
alter table public.tenants add column if not exists migrations_version text default null;
alter table public.tenants add column if not exists migrations_status text default null;
alter table public.tenants add column if not exists migrations_target_version text default null;
alter table public.tenants add column if not exists tracing_mode text not null default 'basic';
alter table public.tenants add column if not exists image_transformation_max_resolution integer null;
alter table public.tenants add column if not exists feature_s3_protocol boolean not null default true;
alter table public.tenants add column if not exists disable_events text[] null;
alter table public.tenants add column if not exists feature_purge_cache boolean not null default false;
alter table public.tenants add column if not exists database_pool_mode text null;
alter table public.tenants add column if not exists feature_iceberg_catalog boolean not null default false;
alter table public.tenants add column if not exists feature_iceberg_catalog_max_namespaces integer not null default 10;
alter table public.tenants add column if not exists feature_iceberg_catalog_max_tables integer not null default 10;
alter table public.tenants add column if not exists feature_iceberg_catalog_max_catalogs integer not null default 2;
alter table public.tenants add column if not exists feature_vector_buckets boolean not null default false;
alter table public.tenants add column if not exists feature_vector_buckets_max_buckets integer not null default 10;
alter table public.tenants add column if not exists feature_vector_buckets_max_indexes integer not null default 5;
alter table public.tenants add column if not exists delete_objects_limit integer null;
alter table public.tenants drop constraint if exists tenants_delete_objects_limit_positive;
alter table public.tenants add constraint tenants_delete_objects_limit_positive
  check (delete_objects_limit is null or delete_objects_limit > 0);
create index if not exists tenants_migration_version_idx
  on public.tenants(cursor_id,migrations_version,migrations_status);

create or replace function public.tenants_update_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_update', '"' || new.id || '"');
  return null;
end;
$$ language plpgsql;
create or replace function public.tenants_delete_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_update', '"' || old.id || '"');
  return null;
end;
$$ language plpgsql;
drop trigger if exists tenants_update_notify_trigger on public.tenants;
create trigger tenants_update_notify_trigger after update on public.tenants
  for each row execute procedure public.tenants_update_notify_trigger();
drop trigger if exists tenants_delete_notify_trigger on public.tenants;
create trigger tenants_delete_notify_trigger after delete on public.tenants
  for each row execute procedure public.tenants_delete_notify_trigger();

create table if not exists public.tenants_s3_credentials (
  id uuid primary key default gen_random_uuid(),
  description text not null,
  tenant_id text references public.tenants(id) on delete cascade,
  access_key text not null,
  secret_key text not null,
  created_at timestamptz not null default now(),
  claims json not null default '{}'
);
alter table public.tenants_s3_credentials add column if not exists claims json not null default '{}';
create index if not exists tenants_s3_credentials_tenant_id_idx
  on public.tenants_s3_credentials(tenant_id);
create unique index if not exists tenants_s3_credentials_access_key_idx
  on public.tenants_s3_credentials(tenant_id,access_key);
create or replace function public.tenants_s3_credentials_update_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_s3_credentials_update', '"' || new.tenant_id || ':' || new.access_key || '"');
  return null;
end;
$$ language plpgsql;
create or replace function public.tenants_s3_credentials_delete_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_s3_credentials_update', '"' || old.tenant_id || ':' || old.access_key || '"');
  return null;
end;
$$ language plpgsql;
drop trigger if exists tenants_s3_credentials_update_notify_trigger on public.tenants_s3_credentials;
create trigger tenants_s3_credentials_update_notify_trigger
  after update on public.tenants_s3_credentials for each row
  execute procedure public.tenants_s3_credentials_update_notify_trigger();
drop trigger if exists tenants_s3_credentials_delete_notify_trigger on public.tenants_s3_credentials;
create trigger tenants_s3_credentials_delete_notify_trigger
  after delete on public.tenants_s3_credentials for each row
  execute procedure public.tenants_s3_credentials_delete_notify_trigger();

create table if not exists public.tenants_jwks (
  id uuid primary key default gen_random_uuid(),
  tenant_id text references public.tenants(id) on delete cascade,
  kind varchar(50) not null,
  content text not null,
  active boolean not null,
  created_at timestamptz not null default now()
);
create index if not exists tenants_jwks_tenant_id_idx on public.tenants_jwks(tenant_id);
create index if not exists tenants_jwks_active_idx on public.tenants_jwks(tenant_id,active);
create unique index if not exists tenants_jwks_unique_active_signing_key_idx
  on public.tenants_jwks(tenant_id)
  where active=true and kind='storage-url-signing-key';
create or replace function public.tenants_jwks_update_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_jwks_update', '"' || new.tenant_id || '"');
  return null;
end;
$$ language plpgsql;
create or replace function public.tenants_jwks_delete_notify_trigger() returns trigger as $$
begin
  perform pg_notify('tenants_jwks_update', '"' || old.tenant_id || '"');
  return null;
end;
$$ language plpgsql;
drop trigger if exists tenants_jwks_insert_notify_trigger on public.tenants_jwks;
create trigger tenants_jwks_insert_notify_trigger
  after insert on public.tenants_jwks for each row
  execute procedure public.tenants_jwks_update_notify_trigger();
drop trigger if exists tenants_jwks_update_notify_trigger on public.tenants_jwks;
create trigger tenants_jwks_update_notify_trigger
  after update on public.tenants_jwks for each row
  execute procedure public.tenants_jwks_update_notify_trigger();
drop trigger if exists tenants_jwks_delete_notify_trigger on public.tenants_jwks;
create trigger tenants_jwks_delete_notify_trigger
  after delete on public.tenants_jwks for each row
  execute procedure public.tenants_jwks_delete_notify_trigger();

revoke all on public.tenants, public.tenants_s3_credentials, public.tenants_jwks
  from public, anon, authenticated, service_role;
revoke all on sequence public.tenants_cursor_id_seq from public, anon, authenticated, service_role;
revoke all on function public.tenants_update_notify_trigger(),
  public.tenants_delete_notify_trigger(),
  public.tenants_s3_credentials_update_notify_trigger(),
  public.tenants_s3_credentials_delete_notify_trigger(),
  public.tenants_jwks_update_notify_trigger(),
  public.tenants_jwks_delete_notify_trigger()
  from public, anon, authenticated, service_role;
`

const tenantMigrationGenerationFenceFunctionSQL = `
create or replace function public.tenants_migration_generation_fence_trigger() returns trigger as $$
declare
  deployed_version text := tg_argv[0];
  writer_version text := nullif(current_setting('go_storage.tenant_migration_generation',true),'');
  reset_version text := nullif(current_setting('go_storage.tenant_migration_reset',true),'');
begin
  if deployed_version !~ '^go-storage-bootstrap-v[1-9][0-9]*$' then
    raise exception 'invalid deployed tenant migration generation';
  end if;

  if tg_op='INSERT' then
    -- Callers, including old binaries, cannot pre-seed a future generation and
    -- lock the deployed worker out of a tenant. The database-owned trigger is
    -- the sole authority for the target on insert.
    new.migrations_target_version := deployed_version;
    return new;
  end if;

  if new.migrations_version is not distinct from old.migrations_version
    and new.migrations_status is not distinct from old.migrations_status
    and new.migrations_target_version is not distinct from old.migrations_target_version then
    return new;
  end if;

  if writer_version is distinct from deployed_version then
    raise exception using
      errcode='55000',
      message=format('tenant migration writer generation %s does not match deployed generation %s',coalesce(writer_version,'<unset>'),deployed_version);
  end if;
  if old.migrations_target_version is distinct from deployed_version then
    raise exception using
      errcode='55000',
      message=format('tenant migration target generation %s does not match deployed generation %s',coalesce(old.migrations_target_version,'<unset>'),deployed_version);
  end if;
  if new.migrations_target_version is distinct from deployed_version then
    raise exception using
      errcode='55000',
      message='tenant migration target generation is database managed';
  end if;
  if new.migrations_version is distinct from old.migrations_version
    and new.migrations_version is distinct from writer_version then
    raise exception using
      errcode='55000',
      message='tenant migration writer may only publish its own generation';
  end if;

  if old.migrations_version is not distinct from old.migrations_target_version
    and upper(coalesce(old.migrations_status,''))='COMPLETED'
    and (new.migrations_version is distinct from old.migrations_version
      or new.migrations_status is distinct from old.migrations_status)
	and not coalesce((
	  reset_version=writer_version
	  and new.migrations_version is not distinct from old.migrations_version
	  and upper(coalesce(new.migrations_status,'')) in ('PENDING','FAILED','FAILED_STALE')
	),false) then
    raise exception using
      errcode='55000',
      message='completed tenant migration state is terminal without an explicit reset';
  end if;

  new.migrations_target_version := deployed_version;
  return new;
end;
$$ language plpgsql;
`

func bootstrapNativeControlPlane(ctx context.Context, tx pgx.Tx) error {
	if _, ok := goBootstrapGeneration(CurrentBootstrapVersion); !ok {
		return fmt.Errorf("invalid current tenant migration generation %q", CurrentBootstrapVersion)
	}
	if _, err := tx.Exec(ctx, `select set_config('go_storage.tenant_migration_generation',$1,true),
set_config('go_storage.tenant_migration_reset','',true)`, CurrentBootstrapVersion); err != nil {
		return fmt.Errorf("fence control-plane migration generation: %w", err)
	}
	if _, err := tx.Exec(ctx, nativeControlPlaneSchema); err != nil {
		return err
	}
	// An earlier generation's trigger deliberately rejects a future writer.
	// Dropping it inside this DDL transaction takes an ACCESS EXCLUSIVE lock, so
	// concurrent old workers cannot write during the target backfill; the new
	// exact-generation trigger becomes visible atomically at commit.
	if _, err := tx.Exec(ctx, `drop trigger if exists tenants_migration_generation_fence_trigger on public.tenants`); err != nil {
		return fmt.Errorf("replace tenant migration generation fence: %w", err)
	}
	if _, err := tx.Exec(ctx, `update public.tenants
set migrations_target_version=$1
where migrations_target_version is distinct from $1`, CurrentBootstrapVersion); err != nil {
		return fmt.Errorf("advance tenant migration generation fence: %w", err)
	}
	if _, err := tx.Exec(ctx, `alter table public.tenants alter column migrations_target_version set not null`); err != nil {
		return fmt.Errorf("require tenant migration generation fence: %w", err)
	}
	if _, err := tx.Exec(ctx, tenantMigrationGenerationFenceFunctionSQL); err != nil {
		return fmt.Errorf("create tenant migration generation fence function: %w", err)
	}
	triggerSQL := fmt.Sprintf(`create trigger tenants_migration_generation_fence_trigger
before insert or update on public.tenants
for each row execute function public.tenants_migration_generation_fence_trigger('%s');
revoke all on function public.tenants_migration_generation_fence_trigger()
from public,anon,authenticated,service_role`, CurrentBootstrapVersion)
	if _, err := tx.Exec(ctx, triggerSQL); err != nil {
		return fmt.Errorf("create tenant migration generation fence trigger: %w", err)
	}
	return nil
}

// LegacyControlPlaneDefaults supplies values that old storage.admin_tenants
// inherited from process configuration instead of persisting per tenant.
type LegacyControlPlaneDefaults struct {
	EncryptionKey string
	AnonKey       string
	DatabaseURL   string
	JWTSecret     string
	ServiceKey    string
}

type legacyTenantRow struct {
	ID                string
	FileSizeLimit     *int64
	Config            map[string]any
	CreatedAt         time.Time
	MigrationVersion  *string
	MigrationStatus   *string
	EncryptedAnon     string
	EncryptedDatabase string
	EncryptedPool     *string
	EncryptedJWT      string
	EncryptedService  string
}

// MigrateLegacyControlPlane copies pre-native Go control data into the native
// public tables. Legacy tables are deliberately retained as a recoverable
// backup. Every insert is conflict-safe and never overwrites native records.
func (p *Pool) MigrateLegacyControlPlane(ctx context.Context, defaults LegacyControlPlaneDefaults) error {
	return p.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:native-control-migration',0))`); err != nil {
			return err
		}
		tenants, err := loadLegacyTenantRows(ctx, tx, defaults)
		if err != nil {
			return err
		}
		for _, tenant := range tenants {
			if err := insertLegacyTenantNative(ctx, tx, tenant); err != nil {
				return fmt.Errorf("migrate legacy tenant %s: %w", tenant.ID, err)
			}
		}
		if err := migrateLegacyS3Credentials(ctx, tx, defaults.EncryptionKey); err != nil {
			return err
		}
		if err := migrateLegacyJWKs(ctx, tx, defaults.EncryptionKey); err != nil {
			return err
		}
		return nil
	})
}

func loadLegacyTenantRows(ctx context.Context, tx pgx.Tx, defaults LegacyControlPlaneDefaults) ([]legacyTenantRow, error) {
	rows, err := tx.Query(ctx, `
select t.id,t.file_size_limit,t.config,t.created_at,m.version,m.status
from storage.admin_tenants t
left join storage.admin_tenant_migrations m on m.tenant_id=t.id
where not exists (select 1 from public.tenants native where native.id=t.id)
  -- Bootstrap owns an empty legacy-shaped default row solely as the local
  -- schema marker parent. It is not a routable multitenant project and has no
  -- credentials to encrypt. Do not manufacture a public tenant from it on a
  -- fresh multitenant control database. A row with explicit config or child
  -- credentials remains a real legacy migration candidate.
  and not (
    t.id='default' and t.file_size_limit is null and t.config='{}'::jsonb
    and not exists (select 1 from storage.admin_s3_credentials c where c.tenant_id=t.id)
    and not exists (select 1 from storage.admin_jwks j where j.tenant_id=t.id)
  )
order by t.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []legacyTenantRow{}
	for rows.Next() {
		var tenant legacyTenantRow
		var raw []byte
		if err := rows.Scan(&tenant.ID, &tenant.FileSizeLimit, &raw, &tenant.CreatedAt, &tenant.MigrationVersion, &tenant.MigrationStatus); err != nil {
			return nil, err
		}
		tenant.Config = map[string]any{}
		if err := json.Unmarshal(raw, &tenant.Config); err != nil {
			return nil, fmt.Errorf("decode legacy tenant %s: %w", tenant.ID, err)
		}
		jwtSecret := firstNonEmpty(jsonString(tenant.Config, "jwtSecret"), defaults.JWTSecret)
		databaseURL := firstNonEmpty(jsonString(tenant.Config, "databaseUrl"), defaults.DatabaseURL)
		anonKey := firstNonEmpty(jsonString(tenant.Config, "anonKey"), defaults.AnonKey)
		serviceKey := firstNonEmpty(jsonString(tenant.Config, "serviceKey"), defaults.ServiceKey)
		if anonKey == "" && jwtSecret != "" {
			anonKey, _ = auth.MintRoleToken(jwtSecret, "anon")
		}
		if serviceKey == "" && jwtSecret != "" {
			serviceKey, _ = auth.MintRoleToken(jwtSecret, "service_role")
		}
		if anonKey == "" || databaseURL == "" || jwtSecret == "" || serviceKey == "" {
			return nil, fmt.Errorf("legacy tenant %s is missing required native secrets", tenant.ID)
		}
		if tenant.EncryptedAnon, err = auth.EncryptOpenSSL(anonKey, defaults.EncryptionKey); err != nil {
			return nil, err
		}
		if tenant.EncryptedDatabase, err = auth.EncryptOpenSSL(databaseURL, defaults.EncryptionKey); err != nil {
			return nil, err
		}
		if databasePoolURL := jsonString(tenant.Config, "databasePoolUrl"); databasePoolURL != "" {
			encryptedPool, encryptErr := auth.EncryptOpenSSL(databasePoolURL, defaults.EncryptionKey)
			if encryptErr != nil {
				return nil, encryptErr
			}
			tenant.EncryptedPool = &encryptedPool
		}
		if tenant.EncryptedJWT, err = auth.EncryptOpenSSL(jwtSecret, defaults.EncryptionKey); err != nil {
			return nil, err
		}
		if tenant.EncryptedService, err = auth.EncryptOpenSSL(serviceKey, defaults.EncryptionKey); err != nil {
			return nil, err
		}
		result = append(result, tenant)
	}
	return result, rows.Err()
}

func insertLegacyTenantNative(ctx context.Context, tx pgx.Tx, tenant legacyTenantRow) error {
	features := jsonObject(tenant.Config, "features")
	image := jsonObject(features, "imageTransformation")
	purge := jsonObject(features, "purgeCache")
	s3 := jsonObject(features, "s3Protocol")
	iceberg := jsonObject(features, "icebergCatalog")
	vector := jsonObject(features, "vectorBuckets")
	fileSize := int64(52428800)
	if tenant.FileSizeLimit != nil {
		fileSize = *tenant.FileSizeLimit
	} else if value, ok := jsonInt64(tenant.Config, "fileSizeLimit"); ok {
		fileSize = value
	}
	return insertLegacyTenantNativeValues(ctx, tx, tenant, fileSize, image, purge, s3, iceberg, vector)
}

func insertLegacyTenantNativeValues(ctx context.Context, tx pgx.Tx, tenant legacyTenantRow, fileSize int64, image, purge, s3, iceberg, vector map[string]any) error {
	var jwks any
	if value, exists := tenant.Config["jwks"]; exists && value != nil {
		encoded, err := json.Marshal(value)
		if err != nil {
			return err
		}
		jwks = string(encoded)
	}
	_, err := tx.Exec(ctx, `
insert into public.tenants(
  id,anon_key,database_url,database_pool_url,max_connections,jwt_secret,jwks,
  service_key,file_size_limit,delete_objects_limit,feature_s3_protocol,
  feature_purge_cache,feature_image_transformation,image_transformation_max_resolution,
  feature_iceberg_catalog,feature_iceberg_catalog_max_namespaces,
  feature_iceberg_catalog_max_tables,feature_iceberg_catalog_max_catalogs,
  feature_vector_buckets,feature_vector_buckets_max_buckets,
  feature_vector_buckets_max_indexes,migrations_version,migrations_status,
  tracing_mode,disable_events,database_pool_mode,created_at
) values(
  $1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,
  $19,$20,$21,$22,$23,$24,$25,$26,$27
)
on conflict(id) do nothing`,
		tenant.ID, tenant.EncryptedAnon, tenant.EncryptedDatabase, tenant.EncryptedPool,
		jsonNullableInt(tenant.Config, "maxConnections"), tenant.EncryptedJWT, jwks,
		tenant.EncryptedService, fileSize, jsonNullableInt(tenant.Config, "deleteObjectsLimit"),
		jsonBoolDefault(s3, "enabled", true), jsonBoolDefault(purge, "enabled", false),
		jsonBoolDefault(image, "enabled", false), jsonNullableInt(image, "maxResolution"),
		jsonBoolDefault(iceberg, "enabled", false), jsonIntDefault(iceberg, "maxNamespaces", 10),
		jsonIntDefault(iceberg, "maxTables", 10), jsonIntDefault(iceberg, "maxCatalogs", 2),
		jsonBoolDefault(vector, "enabled", false), jsonIntDefault(vector, "maxBuckets", 10),
		jsonIntDefault(vector, "maxIndexes", 5), tenant.MigrationVersion, tenant.MigrationStatus,
		firstNonEmpty(jsonString(tenant.Config, "tracingMode"), "basic"), jsonStringSlice(tenant.Config, "disableEvents"),
		jsonNullableString(tenant.Config, "databasePoolMode"), tenant.CreatedAt)
	return err
}

func migrateLegacyS3Credentials(ctx context.Context, tx pgx.Tx, encryptionKey string) error {
	rows, err := tx.Query(ctx, `
select id::text,tenant_id,access_key,secret_key,description,claims,created_at
from storage.admin_s3_credentials order by created_at,id`)
	if err != nil {
		return err
	}
	type credential struct {
		ID, TenantID, AccessKey, SecretKey, Description string
		Claims                                          []byte
		CreatedAt                                       time.Time
	}
	values := []credential{}
	for rows.Next() {
		var value credential
		if err := rows.Scan(&value.ID, &value.TenantID, &value.AccessKey, &value.SecretKey, &value.Description, &value.Claims, &value.CreatedAt); err != nil {
			rows.Close()
			return err
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, value := range values {
		encrypted, err := auth.EncryptOpenSSL(value.SecretKey, encryptionKey)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
insert into public.tenants_s3_credentials(id,tenant_id,access_key,secret_key,description,claims,created_at)
values($1,$2,$3,$4,$5,$6::json,$7)
on conflict do nothing`, value.ID, value.TenantID, value.AccessKey, encrypted, value.Description, string(value.Claims), value.CreatedAt); err != nil {
			return fmt.Errorf("migrate legacy S3 credential %s: %w", value.ID, err)
		}
	}
	return nil
}

func migrateLegacyJWKs(ctx context.Context, tx pgx.Tx, encryptionKey string) error {
	rows, err := tx.Query(ctx, `
select kid,tenant_id,kind,jwk,active,created_at
from storage.admin_jwks order by created_at,kid`)
	if err != nil {
		return err
	}
	type legacyJWK struct {
		KID, TenantID, Kind string
		JWK                 []byte
		Active              bool
		CreatedAt           time.Time
	}
	values := []legacyJWK{}
	for rows.Next() {
		var value legacyJWK
		if err := rows.Scan(&value.KID, &value.TenantID, &value.Kind, &value.JWK, &value.Active, &value.CreatedAt); err != nil {
			rows.Close()
			return err
		}
		if !json.Valid(value.JWK) {
			rows.Close()
			return fmt.Errorf("legacy JWK %s is invalid JSON", value.KID)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()
	for _, value := range values {
		id := legacyJWKID(value.TenantID, value.KID)
		encrypted, err := auth.EncryptOpenSSL(string(value.JWK), encryptionKey)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
insert into public.tenants_jwks(id,tenant_id,kind,content,active,created_at)
values($1,$2,$3,$4,$5,$6)
on conflict do nothing`, id, value.TenantID, value.Kind, encrypted, value.Active, value.CreatedAt); err != nil {
			return fmt.Errorf("migrate legacy JWK %s: %w", value.KID, err)
		}
	}
	return nil
}

func legacyJWKID(tenantID, kid string) uuid.UUID {
	if separator := strings.LastIndexByte(kid, '_'); separator >= 0 {
		if parsed, err := uuid.Parse(kid[separator+1:]); err == nil {
			return parsed
		}
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte("go-storage:legacy-jwk:"+tenantID+":"+kid))
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func jsonObject(values map[string]any, key string) map[string]any {
	value, _ := values[key].(map[string]any)
	if value == nil {
		return map[string]any{}
	}
	return value
}

func jsonString(values map[string]any, key string) string {
	value, _ := values[key].(string)
	return value
}

func jsonNullableString(values map[string]any, key string) any {
	if value, exists := values[key]; exists {
		if value == nil {
			return nil
		}
		if text, ok := value.(string); ok {
			return text
		}
	}
	return nil
}

func jsonInt64(values map[string]any, key string) (int64, bool) {
	value, exists := values[key]
	if !exists || value == nil {
		return 0, false
	}
	switch typed := value.(type) {
	case float64:
		return int64(typed), true
	case int64:
		return typed, true
	case json.Number:
		parsed, err := typed.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

func jsonNullableInt(values map[string]any, key string) any {
	if value, ok := jsonInt64(values, key); ok {
		return value
	}
	return nil
}

func jsonIntDefault(values map[string]any, key string, fallback int) int {
	if value, ok := jsonInt64(values, key); ok {
		return int(value)
	}
	return fallback
}

func jsonBoolDefault(values map[string]any, key string, fallback bool) bool {
	value, ok := values[key].(bool)
	if !ok {
		return fallback
	}
	return value
}

func jsonStringSlice(values map[string]any, key string) any {
	raw, exists := values[key]
	if !exists || raw == nil {
		return nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		value, ok := item.(string)
		if !ok {
			return nil
		}
		result = append(result, value)
	}
	return result
}
