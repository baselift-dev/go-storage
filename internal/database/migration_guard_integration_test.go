package database

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestMigrationSourceGuardRefusesNativeConversionIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)

	fresh, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Kind != MigrationSourceEmpty || fresh.Fingerprint == "" {
		t.Fatalf("fresh source = %+v", fresh)
	}
	if _, err := db.pool.Exec(t.Context(), `create schema storage; create function storage.unowned_probe() returns integer language sql immutable as 'select 1'`); err != nil {
		t.Fatal(err)
	}
	unknown, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if unknown.Kind != MigrationSourceUnknown || unknown.StorageObjectCount == 0 {
		t.Fatalf("function-only source = %+v, want unknown", unknown)
	}
	if _, err := db.pool.Exec(t.Context(), `create or replace function storage.unowned_probe() returns integer language sql immutable as 'select 2'`); err != nil {
		t.Fatal(err)
	}
	changedFunction, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if changedFunction.Fingerprint == unknown.Fingerprint {
		t.Fatal("migration fingerprint did not include storage function definition")
	}
	if _, err := db.pool.Exec(t.Context(), `drop schema storage cascade`); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
create schema storage;
create table storage.migrations(
  id integer primary key,
  name varchar(100) unique not null,
  hash varchar(40) not null,
  executed_at timestamp default current_timestamp
);
insert into storage.migrations(id,name,hash) values(60,'optimize-existing-functions-again',repeat('a',40));`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	native, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if native.Kind != MigrationSourceNative || native.NativeMigrationCount != 1 || native.NativeLatestID == nil || *native.NativeLatestID != 60 {
		t.Fatalf("native source = %+v", native)
	}
	if _, err := db.pool.Exec(t.Context(), `
create table storage.admin_tenant_migrations(
  tenant_id text primary key, version text not null, status text not null, updated_at timestamptz not null default now()
);`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `insert into storage.admin_tenant_migrations(tenant_id,version,status)
values('default',$1,'COMPLETED')`, CurrentBootstrapVersion); err != nil {
		t.Fatal(err)
	}
	hybrid, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if hybrid.Kind != MigrationSourceUnknown {
		t.Fatalf("unproven native/Go hybrid source = %+v, want unknown", hybrid)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("current-marker native hybrid Bootstrap() = %v", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "ownership audit") {
		t.Fatalf("current-marker native hybrid RequireCurrentBootstrap() = %v", err)
	}
	if _, err := db.pool.Exec(t.Context(), `drop table storage.admin_tenant_migrations`); err != nil {
		t.Fatal(err)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "in-place migration") {
		t.Fatalf("unguarded native Bootstrap() = %v", err)
	}
	var adminTable string
	if err := db.pool.QueryRow(t.Context(), `select coalesce(to_regclass('storage.admin_tenants')::text,'')`).Scan(&adminTable); err != nil {
		t.Fatal(err)
	}
	if adminTable != "" {
		t.Fatalf("refused migration mutated schema: %s", adminTable)
	}

	policy := BootstrapPolicy{
		ExpectedSourceFingerprint:   native.Fingerprint,
		BackupReference:             "test-snapshot-before-native-conversion",
		AcknowledgeNoBinaryRollback: true,
		RequireExactSource:          true,
	}
	if err := db.BootstrapWithPolicy(t.Context(), policy); err == nil || !strings.Contains(err.Error(), "in-place migration") {
		t.Fatalf("exact native conversion was not refused: %v", err)
	}
	unchanged, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if unchanged.Kind != MigrationSourceNative || unchanged.Fingerprint != native.Fingerprint {
		t.Fatalf("refused native source changed: before=%+v after=%+v", native, unchanged)
	}
}

func TestMigrationSourceGuardRefusesManagedPublicCollisionIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if _, err := db.pool.Exec(t.Context(), `create table public.tenants(id integer primary key)`); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceUnknown || source.ManagedPublicObjects != 1 {
		t.Fatalf("managed public collision source = %+v, want unknown with one object", source)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("Bootstrap() with managed public collision = %v, want refusal", err)
	}
	var storageSchema, tenantType string
	if err := db.pool.QueryRow(t.Context(), `select
  coalesce(to_regnamespace('storage')::text,''),
  format_type(a.atttypid,a.atttypmod)
from pg_attribute a
where a.attrelid='public.tenants'::regclass and a.attname='id'`).Scan(&storageSchema, &tenantType); err != nil {
		t.Fatal(err)
	}
	if storageSchema != "" || tenantType != "integer" {
		t.Fatalf("refused public collision was mutated: storage=%q tenant id type=%q", storageSchema, tenantType)
	}
}

func TestBootstrapRefusesPreV9MarkerWithoutDatabaseIdentityIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
drop table storage.go_storage_database_identity;
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v7',status='COMPLETED'
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at
) values('go-storage','sha256:test-v7-source','go-storage-bootstrap-v6','go-storage-bootstrap-v7','COMPLETED',now())`); err != nil {
		t.Fatal(err)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("Bootstrap() pre-v9 identity-less marker = %v, want refusal", err)
	}
	var marker string
	if err := db.pool.QueryRow(t.Context(), `select version from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if marker != "go-storage-bootstrap-v7" {
		t.Fatalf("refused pre-v9 source changed marker to %q", marker)
	}
}

func TestV8MarkerWithoutDatabaseIdentityIsUnownedIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v8',status='COMPLETED',updated_at=now()
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values('go-storage','sha256:test-v8-identity','go-storage-bootstrap-v7','go-storage-bootstrap-v8','COMPLETED',now(),now());
drop table storage.go_storage_database_identity`); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceUnknown || source.GoOwnershipProven {
		t.Fatalf("identity-less v8 source = %+v, want unknown", source)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("Bootstrap() identity-less v8 = %v, want refusal", err)
	}
	var marker string
	if err := db.pool.QueryRow(t.Context(), `select version from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if marker != "go-storage-bootstrap-v8" {
		t.Fatalf("refused identity-less v8 changed marker to %q", marker)
	}
}

func TestCurrentBootstrapRejectsManagedPublicSchemaDriftIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	before, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
alter table public.iceberg_tables alter column metadata_cache drop default;
alter table public.iceberg_tables alter column metadata_cache type text using metadata_cache::text`); err != nil {
		t.Fatal(err)
	}
	after, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if after.Fingerprint == before.Fingerprint {
		t.Fatal("migration fingerprint did not include managed public table drift")
	}
	for name, operation := range map[string]func(context.Context) error{
		"RequireCurrentBootstrap":     db.RequireCurrentBootstrap,
		"Bootstrap current fast path": db.Bootstrap,
	} {
		if err := operation(t.Context()); err == nil || !strings.Contains(err.Error(), "public.iceberg_tables.metadata_cache") {
			t.Fatalf("%s after managed public type drift = %v, want invariant failure", name, err)
		}
	}
}

func TestCurrentBootstrapRejectsMissingCoreRelationIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `drop table storage.objects cascade`); err != nil {
		t.Fatal(err)
	}
	for name, operation := range map[string]func(context.Context) error{
		"RequireCurrentBootstrap":     db.RequireCurrentBootstrap,
		"Bootstrap current fast path": db.Bootstrap,
	} {
		if err := operation(t.Context()); err == nil || !strings.Contains(err.Error(), "storage.objects") {
			t.Fatalf("%s after relation drop = %v, want invariant failure", name, err)
		}
	}
}

func TestMigrationSourceGuardRefusesPreexistingManagedNamespacesIntegration(t *testing.T) {
	for _, test := range []struct {
		name   string
		create string
		queue  bool
	}{
		{name: "storage namespace", create: `
do $$ begin create role anon nologin noinherit; exception when duplicate_object then null; end $$;
create schema storage authorization anon`},
		{name: "pgboss namespace", create: `
do $$ begin create role anon nologin noinherit; exception when duplicate_object then null; end $$;
create schema pgboss_v10 authorization anon`, queue: true},
		{name: "unsafe public create", create: `grant create on schema public to public`},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if _, err := db.pool.Exec(t.Context(), test.create); err != nil {
				t.Fatal(err)
			}
			source, err := db.InspectMigrationSource(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if source.Kind != MigrationSourceUnknown {
				t.Fatalf("preexisting namespace source = %+v, want unknown", source)
			}
			if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
				t.Fatalf("Bootstrap() = %v, want unowned refusal", err)
			}
			if test.queue {
				if err := db.BootstrapQueue(t.Context()); err == nil || !strings.Contains(err.Error(), "unsafe pg-boss") {
					t.Fatalf("BootstrapQueue() = %v, want unsafe ownership refusal", err)
				}
			}
			var storageObjects, queueObjects int
			if err := db.pool.QueryRow(t.Context(), `select
  coalesce((select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname='storage'),0),
  coalesce((select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname='pgboss_v10'),0)`).Scan(&storageObjects, &queueObjects); err != nil {
				t.Fatal(err)
			}
			if storageObjects != 0 || queueObjects != 0 {
				t.Fatalf("refused bootstrap created relations: storage=%d pgboss=%d", storageObjects, queueObjects)
			}
		})
	}
}

func TestMigrationSourceGuardRefusesUnsafePublicOwnerIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	evilRole := "go_storage_evil_owner_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := db.pool.Exec(t.Context(), "create role "+pgx.Identifier{evilRole}.Sanitize()+" nologin"); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		var databaseOwner string
		if err := db.pool.QueryRow(context.Background(), `select pg_get_userbyid(datdba) from pg_database where datname=current_database()`).Scan(&databaseOwner); err == nil {
			_, _ = db.pool.Exec(context.Background(), "alter schema public owner to "+pgx.Identifier{databaseOwner}.Sanitize())
		}
		_, _ = db.pool.Exec(context.Background(), "drop role if exists "+pgx.Identifier{evilRole}.Sanitize())
	}
	t.Cleanup(restore)
	if _, err := db.pool.Exec(t.Context(), "alter schema public owner to "+pgx.Identifier{evilRole}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceUnknown || !source.UnsafePublicOwner {
		t.Fatalf("unsafe public owner source = %+v", source)
	}
	if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
		t.Fatalf("Bootstrap() = %v, want refusal", err)
	}
	var owner string
	if err := db.pool.QueryRow(t.Context(), `select pg_get_userbyid(nspowner) from pg_namespace where nspname='public'`).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	if owner != evilRole {
		t.Fatalf("refused Bootstrap changed public owner to %q", owner)
	}
	restore()
}

func TestMigrationSourceGuardRefusesUnsafeApplicationRolesIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	for _, test := range []struct {
		name string
		sql  string
	}{
		{name: "anon login", sql: `alter role anon login`},
		{name: "service role superuser", sql: `alter role service_role superuser`},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, err := db.pool.Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())
			if _, err := tx.Exec(t.Context(), `
do $$ begin create role anon nologin noinherit; exception when duplicate_object then null; end $$;
do $$ begin create role service_role nologin noinherit bypassrls; exception when duplicate_object then null; end $$;`); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(t.Context(), test.sql); err != nil {
				t.Fatal(err)
			}
			source, err := inspectMigrationSource(t.Context(), tx)
			if err != nil {
				t.Fatal(err)
			}
			if source.Kind != MigrationSourceUnknown || !source.UnsafeAppRoles {
				t.Fatalf("unsafe role source = %+v", source)
			}
			if err := validateBootstrapSource(source, BootstrapPolicy{}); err == nil || !strings.Contains(err.Error(), "unowned") {
				t.Fatalf("unsafe role validation = %v", err)
			}
		})
	}
}

func TestMigrationSourceGuardRefusesApplicationRoleMembershipIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	parentRole := "go_storage_member_parent_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	quotedParent := pgx.Identifier{parentRole}.Sanitize()
	if _, err := db.pool.Exec(t.Context(), "create role "+quotedParent+" nologin"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = db.pool.Exec(context.Background(), "revoke "+quotedParent+" from anon")
		_, _ = db.pool.Exec(context.Background(), "drop role if exists "+quotedParent)
	})
	grant := func() {
		t.Helper()
		if _, err := db.pool.Exec(t.Context(), "grant "+quotedParent+" to anon"); err != nil {
			t.Fatal(err)
		}
	}
	revoke := func() {
		t.Helper()
		if _, err := db.pool.Exec(t.Context(), "revoke "+quotedParent+" from anon"); err != nil {
			t.Fatal(err)
		}
	}

	grant()
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceUnknown || !source.UnsafeAppRoles {
		t.Fatalf("application role membership source = %+v, want unsafe unknown", source)
	}
	if err := db.Bootstrap(t.Context()); err == nil {
		t.Fatal("Bootstrap() accepted preexisting application role membership")
	}
	var schemaExists bool
	if err := db.pool.QueryRow(t.Context(), `select to_regclass('storage.admin_tenants') is not null`).Scan(&schemaExists); err != nil {
		t.Fatal(err)
	}
	if schemaExists {
		t.Fatal("refused Bootstrap mutated the storage schema")
	}

	revoke()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() after membership removal: %v", err)
	}
	grant()
	if err := db.Bootstrap(t.Context()); err == nil || (!strings.Contains(err.Error(), "role anon") && !strings.Contains(err.Error(), "unowned")) {
		t.Fatalf("current Bootstrap() after role membership = %v, want fail-closed refusal", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || (!strings.Contains(err.Error(), "role anon") && !strings.Contains(err.Error(), "ownership audit")) {
		t.Fatalf("RequireCurrentBootstrap() after role membership = %v, want fail-closed refusal", err)
	}
}

func TestCurrentBootstrapRejectsManagedObjectOwnerDriftIntegration(t *testing.T) {
	for _, test := range []struct {
		name       string
		alter      func(string) string
		restore    func(string) string
		ownerQuery string
	}{
		{
			name: "relation owner",
			alter: func(role string) string {
				return "alter table storage.objects owner to " + pgx.Identifier{role}.Sanitize()
			},
			restore: func(role string) string {
				return "alter table storage.objects owner to " + pgx.Identifier{role}.Sanitize()
			},
			ownerQuery: `select pg_get_userbyid(relowner) from pg_class where oid='storage.objects'::regclass`,
		},
		{
			name: "enum owner",
			alter: func(role string) string {
				return "alter type storage.buckettype owner to " + pgx.Identifier{role}.Sanitize()
			},
			restore: func(role string) string {
				return "alter type storage.buckettype owner to " + pgx.Identifier{role}.Sanitize()
			},
			ownerQuery: `select pg_get_userbyid(typowner) from pg_type where oid='storage.buckettype'::regtype`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			evilRole := "go_storage_evil_object_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			if _, err := db.pool.Exec(t.Context(), "create role "+pgx.Identifier{evilRole}.Sanitize()+" nologin"); err != nil {
				t.Fatal(err)
			}
			var databaseOwner string
			if err := db.pool.QueryRow(t.Context(), `select pg_get_userbyid(datdba) from pg_database where datname=current_database()`).Scan(&databaseOwner); err != nil {
				t.Fatal(err)
			}
			restore := func() {
				_, _ = db.pool.Exec(context.Background(), test.restore(databaseOwner))
				_, _ = db.pool.Exec(context.Background(), "drop role if exists "+pgx.Identifier{evilRole}.Sanitize())
			}
			t.Cleanup(restore)
			if _, err := db.pool.Exec(t.Context(), test.alter(evilRole)); err != nil {
				t.Fatal(err)
			}
			for name, operation := range map[string]func(context.Context) error{
				"RequireCurrentBootstrap":     db.RequireCurrentBootstrap,
				"Bootstrap current fast path": db.Bootstrap,
			} {
				if err := operation(t.Context()); err == nil ||
					(!strings.Contains(err.Error(), "unsafe migration source") && !strings.Contains(err.Error(), "ownership audit")) {
					t.Fatalf("%s after owner drift = %v, want refusal", name, err)
				}
			}
			var owner string
			if err := db.pool.QueryRow(t.Context(), test.ownerQuery).Scan(&owner); err != nil {
				t.Fatal(err)
			}
			if owner != evilRole {
				t.Fatalf("refused current gate changed object owner to %q", owner)
			}
			restore()
		})
	}
}

func TestCurrentBootstrapRejectsSensitiveACLToArbitraryRoleIntegration(t *testing.T) {
	for _, test := range []struct {
		name   string
		grant  func(string) string
		revoke func(string) string
	}{
		{
			name: "migration history relation",
			grant: func(role string) string {
				return "grant select,insert,update on storage.go_storage_migration_history to " + pgx.Identifier{role}.Sanitize()
			},
			revoke: func(role string) string {
				return "revoke all on storage.go_storage_migration_history from " + pgx.Identifier{role}.Sanitize()
			},
		},
		{
			name: "generation fence routine",
			grant: func(role string) string {
				return "grant execute on function public.tenants_migration_generation_fence_trigger() to " + pgx.Identifier{role}.Sanitize()
			},
			revoke: func(role string) string {
				return "revoke all on function public.tenants_migration_generation_fence_trigger() from " + pgx.Identifier{role}.Sanitize()
			},
		},
		{
			name: "migration marker column privileges",
			grant: func(role string) string {
				identifier := pgx.Identifier{role}.Sanitize()
				return "grant usage on schema storage to " + identifier + "; grant update(version,status) on storage.admin_tenant_migrations to " + identifier
			},
			revoke: func(role string) string {
				identifier := pgx.Identifier{role}.Sanitize()
				return "revoke update(version,status) on storage.admin_tenant_migrations from " + identifier + "; revoke usage on schema storage from " + identifier
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			role := "go_storage_acl_probe_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			if _, err := db.pool.Exec(t.Context(), "create role "+pgx.Identifier{role}.Sanitize()+" nologin"); err != nil {
				t.Fatal(err)
			}
			cleanup := func() {
				_, _ = db.pool.Exec(context.Background(), test.revoke(role))
				_, _ = db.pool.Exec(context.Background(), "drop role if exists "+pgx.Identifier{role}.Sanitize())
			}
			t.Cleanup(cleanup)
			if _, err := db.pool.Exec(t.Context(), test.grant(role)); err != nil {
				t.Fatal(err)
			}

			source, err := db.InspectMigrationSource(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !source.UnsafeManagedACLs || source.Kind != MigrationSourceUnknown || source.GoOwnershipProven {
				t.Fatalf("source with arbitrary sensitive ACL = %+v, want unowned", source)
			}
			if err := db.verifyBootstrapInvariants(t.Context()); err == nil || !strings.Contains(err.Error(), "sensitive") {
				t.Fatalf("bootstrap invariants after arbitrary sensitive ACL = %v, want sensitive privilege refusal", err)
			}
			for name, operation := range map[string]func(context.Context) error{
				"Bootstrap current fast path": db.Bootstrap,
				"RequireCurrentBootstrap":     db.RequireCurrentBootstrap,
			} {
				if err := operation(t.Context()); err == nil ||
					(!strings.Contains(err.Error(), "unowned") && !strings.Contains(err.Error(), "ownership audit")) {
					t.Fatalf("%s after arbitrary sensitive ACL = %v, want fail-closed refusal", name, err)
				}
			}
			var version, status string
			if err := db.pool.QueryRow(t.Context(), `select version,status
from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&version, &status); err != nil {
				t.Fatal(err)
			}
			if version != CurrentBootstrapVersion || status != "COMPLETED" {
				t.Fatalf("refused ACL drift changed marker to (%q,%q)", version, status)
			}
			cleanup()
		})
	}
}

func TestCurrentBootstrapPolicyChecksExplicitFingerprintIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BootstrapWithPolicy(t.Context(), BootstrapPolicy{ExpectedSourceFingerprint: source.Fingerprint}); err != nil {
		t.Fatalf("current no-op with matching fingerprint = %v", err)
	}
	if err := db.BootstrapWithPolicy(t.Context(), BootstrapPolicy{ExpectedSourceFingerprint: "sha256:wrong"}); err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
		t.Fatalf("current no-op with mismatched fingerprint = %v", err)
	}
}

func TestRepairBootstrapRejectsNonCurrentSourceTOCTOUIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v10',status='COMPLETED',updated_at=now()
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values(
  'go-storage','sha256:test-v10-source','go-storage-bootstrap-v9',
  'go-storage-bootstrap-v10','COMPLETED',now(),now()
);
create function storage.test_mutate_migration_source() returns trigger
language plpgsql as $trigger$
begin
  execute $ddl$create function storage.test_toctou_probe() returns integer language sql immutable as 'select 1'$ddl$;
  return new;
end
$trigger$;
create trigger test_mutate_migration_source
before insert or update on storage.go_storage_migration_history
for each row when (new.target_version='go-storage-bootstrap-v11')
execute function storage.test_mutate_migration_source()`); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceGo || source.GoVersion != "go-storage-bootstrap-v10" || !source.GoOwnershipProven {
		t.Fatalf("v10 source = %+v", source)
	}
	policy := BootstrapPolicy{
		ExpectedSourceFingerprint:   source.Fingerprint,
		BackupReference:             "test-pitr-before-v10-repair",
		AcknowledgeNoBinaryRollback: true,
		RequireExactSource:          true,
	}
	if err := db.RepairBootstrapWithPolicy(t.Context(), policy); err == nil || !strings.Contains(err.Error(), "source changed after preflight") {
		t.Fatalf("RepairBootstrapWithPolicy() = %v, want TOCTOU refusal", err)
	}
	var probeExists bool
	if err := db.pool.QueryRow(t.Context(), `select to_regprocedure('storage.test_toctou_probe()') is not null`).Scan(&probeExists); err != nil {
		t.Fatal(err)
	}
	if !probeExists {
		t.Fatal("test preflight mutator did not execute")
	}
	var marker string
	if err := db.pool.QueryRow(t.Context(), `select version from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if marker != "go-storage-bootstrap-v10" {
		t.Fatalf("refused non-current repair changed marker to %q", marker)
	}
}

func TestBootstrapRejectsNonAdjacentV9ToV11Integration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v9',status='COMPLETED',updated_at=now()
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values(
  'go-storage','sha256:non-adjacent-v9-source','go-storage-bootstrap-v8',
  'go-storage-bootstrap-v9','COMPLETED',now(),now()
)`); err != nil {
		t.Fatal(err)
	}
	err := db.Bootstrap(t.Context())
	if err == nil || !strings.Contains(err.Error(), `only upgrades "go-storage-bootstrap-v10" to "go-storage-bootstrap-v11"`) {
		t.Fatalf("Bootstrap() v9 -> v11 = %v, want non-adjacent refusal", err)
	}
	var marker string
	if err := db.pool.QueryRow(t.Context(), `select version from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&marker); err != nil {
		t.Fatal(err)
	}
	if marker != "go-storage-bootstrap-v9" {
		t.Fatalf("refused v9 source changed marker to %q", marker)
	}
}

func TestMigrationOwnershipRejectsInvalidCompletedAuditEdgeIntegration(t *testing.T) {
	tests := []struct {
		name              string
		targetVersion     string
		sourceKind        string
		sourceVersion     string
		sourceVersionNull bool
		completedAt       bool
	}{
		{name: "wrong source kind", sourceKind: string(MigrationSourceNative), sourceVersion: "go-storage-bootstrap-v9", completedAt: true},
		{name: "non adjacent source", sourceKind: string(MigrationSourceGo), sourceVersion: "go-storage-bootstrap-v8", completedAt: true},
		{name: "missing completion timestamp", sourceKind: string(MigrationSourceGo), sourceVersion: "go-storage-bootstrap-v9"},
		{name: "fresh edge carries source version", sourceKind: string(MigrationSourceEmpty), sourceVersion: "go-storage-bootstrap-v9", completedAt: true},
		{name: "non canonical fresh target", targetVersion: "foreign-v11", sourceKind: string(MigrationSourceEmpty), sourceVersionNull: true, completedAt: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			targetVersion := test.targetVersion
			if targetVersion == "" {
				targetVersion = previousBootstrapVersion
			}
			var sourceVersion any = test.sourceVersion
			if test.sourceVersionNull {
				sourceVersion = nil
			}
			var completedAt any
			if test.completedAt {
				completedAt = time.Now().UTC()
			}
			if _, err := db.pool.Exec(t.Context(), `with storage_marker as (
  update storage.admin_tenant_migrations
  set version=$1,status='COMPLETED',updated_at=now()
  where tenant_id='default'
  returning 1
), queue_marker as (
  update pgboss_v10.go_storage_queue_identity
  set version=$1
  where singleton=true and exists(select 1 from storage_marker)
  returning 1
)
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) select $2,$3,$4,$1,'COMPLETED',$5,now() from queue_marker`, targetVersion,
				test.sourceKind, "sha256:invalid-v10-edge-"+strings.ReplaceAll(test.name, " ", "-"),
				sourceVersion, completedAt); err != nil {
				t.Fatal(err)
			}
			source, err := db.InspectMigrationSource(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if source.Kind != MigrationSourceUnknown || source.GoOwnershipProven {
				t.Fatalf("invalid completed edge source = %+v, want unowned", source)
			}
			if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "unowned") {
				t.Fatalf("Bootstrap() with invalid completed edge = %v, want refusal", err)
			}
			var storageMarker, queueMarker string
			if err := db.pool.QueryRow(t.Context(), `select
  (select version from storage.admin_tenant_migrations where tenant_id='default'),
  (select version from pgboss_v10.go_storage_queue_identity where singleton=true)`).Scan(&storageMarker, &queueMarker); err != nil {
				t.Fatal(err)
			}
			if storageMarker != targetVersion || queueMarker != targetVersion {
				t.Fatalf("refused edge changed markers to storage=%q queue=%q", storageMarker, queueMarker)
			}
		})
	}
}

func TestMigrationOwnershipRejectsInvalidPendingRecoveryEdgeIntegration(t *testing.T) {
	for _, test := range []struct {
		name                    string
		sourceVersion           string
		deleteCompleted         bool
		forgeInvalidPredecessor bool
	}{
		{name: "non adjacent source", sourceVersion: "go-storage-bootstrap-v9"},
		{name: "adjacent edge with forged predecessor", sourceVersion: previousBootstrapVersion, forgeInvalidPredecessor: true},
		{name: "self edge without completed prerequisite", sourceVersion: CurrentBootstrapVersion, deleteCompleted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			if test.deleteCompleted {
				if _, err := db.pool.Exec(t.Context(), `delete from storage.go_storage_migration_history where status='COMPLETED'`); err != nil {
					t.Fatal(err)
				}
			}
			if test.forgeInvalidPredecessor {
				// This row looks completed but v8 is not the adjacent source of v10.
				// Pending recovery must validate the predecessor edge, not merely find
				// any COMPLETED row with the claimed target string.
				if _, err := db.pool.Exec(t.Context(), `insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values('go-storage','sha256:forged-v10-predecessor','go-storage-bootstrap-v8',$1,'COMPLETED',now(),now())`, previousBootstrapVersion); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.pool.Exec(t.Context(), `with deleted_marker as (
  delete from storage.admin_tenant_migrations where tenant_id='default'
  returning 1
)
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,updated_at
) select 'go-storage',$2,$3,$1,'FAILED',now()
from deleted_marker`, CurrentBootstrapVersion, "sha256:invalid-pending-"+strings.ReplaceAll(test.name, " ", "-"), test.sourceVersion); err != nil {
				t.Fatal(err)
			}
			source, err := db.InspectMigrationSource(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if source.Kind != MigrationSourceUnknown || source.GoOwnershipProven {
				t.Fatalf("invalid pending edge source = %+v, want unowned", source)
			}
		})
	}
}

func TestMigrationOwnershipAcceptsPendingCurrentRepairWithCompletedPrerequisiteIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `with deleted_marker as (
  delete from storage.admin_tenant_migrations where tenant_id='default'
  returning 1
)
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,updated_at
) select 'go-storage','sha256:valid-pending-current-repair',$1,$1,'FAILED',now()
from deleted_marker`, CurrentBootstrapVersion); err != nil {
		t.Fatal(err)
	}
	source, err := db.InspectMigrationSource(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if source.Kind != MigrationSourceGo || !source.GoOwnershipProven || source.GoVersion != "" ||
		source.GoPendingTarget != CurrentBootstrapVersion || source.GoPendingSourceVersion != CurrentBootstrapVersion {
		t.Fatalf("pending current repair source = %+v, want proven repair recovery", source)
	}
}
