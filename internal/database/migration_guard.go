package database

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// MigrationSourceKind identifies who owns the schema that storage-migrate is
// about to change. Native Storage and the Go rewrite intentionally have
// different migration histories; treating both as an unversioned collection
// of tables makes an in-place takeover impossible to audit or reproduce.
type MigrationSourceKind string

const (
	MigrationSourceEmpty   MigrationSourceKind = "empty"
	MigrationSourceGo      MigrationSourceKind = "go-storage"
	MigrationSourceNative  MigrationSourceKind = "supabase-storage-native"
	MigrationSourceUnknown MigrationSourceKind = "unknown"
)

// ErrUnsafeMigrationSource lets authenticated control-plane handlers retain a
// useful operator error while public tenant routing returns a generic failure.
var ErrUnsafeMigrationSource = errors.New("unsafe migration source")

func unsafeMigrationSourceError(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnsafeMigrationSource, fmt.Sprintf(format, args...))
}

// MigrationSource is safe to print. It contains a schema fingerprint and
// migration metadata, never database credentials or table contents.
type MigrationSource struct {
	Kind                   MigrationSourceKind `json:"kind"`
	Fingerprint            string              `json:"fingerprint"`
	GoVersion              string              `json:"goVersion,omitempty"`
	GoStatus               string              `json:"goStatus,omitempty"`
	GoOwnershipProven      bool                `json:"goOwnershipProven"`
	GoPendingTarget        string              `json:"goPendingTarget,omitempty"`
	GoPendingStatus        string              `json:"goPendingStatus,omitempty"`
	GoPendingSourceKind    string              `json:"goPendingSourceKind,omitempty"`
	GoPendingSourceVersion string              `json:"goPendingSourceVersion,omitempty"`
	NativeMigrationCount   int                 `json:"nativeMigrationCount,omitempty"`
	NativeLatestID         *int                `json:"nativeLatestId,omitempty"`
	NativeLatestName       string              `json:"nativeLatestName,omitempty"`
	StorageRelationCount   int                 `json:"storageRelationCount"`
	StorageObjectCount     int                 `json:"storageObjectCount"`
	StorageSchemaExists    bool                `json:"storageSchemaExists"`
	PgBossSchemaExists     bool                `json:"pgBossSchemaExists"`
	PgBossObjectCount      int                 `json:"pgBossObjectCount"`
	ManagedPublicObjects   int                 `json:"managedPublicObjectCount"`
	UnsafePublicCreate     bool                `json:"unsafePublicSchemaCreate"`
	UnsafePublicOwner      bool                `json:"unsafePublicSchemaOwner"`
	UnsafeStorageSchema    bool                `json:"unsafeStorageSchema"`
	UnsafePgBossSchema     bool                `json:"unsafePgBossSchema"`
	UnsafeManagedOwners    bool                `json:"unsafeManagedObjectOwners"`
	UnsafeManagedACLs      bool                `json:"unsafeManagedObjectPrivileges"`
	UnsafeAppRoles         bool                `json:"unsafeApplicationRoles"`
}

// BootstrapPolicy is used by the dedicated migration binary. Normal runtime
// Bootstrap calls permit fresh and Go-owned schemas, but never take over a
// native or unknown database. A non-empty production upgrade can make the
// stronger preflight proof mandatory with RequireExactSource.
type BootstrapPolicy struct {
	ExpectedSourceFingerprint   string
	BackupReference             string
	AcknowledgeNoBinaryRollback bool
	RequireExactSource          bool
	RequireRecoveryPoint        bool
}

// BootstrapWithPolicy applies the Go schema after validating the source under
// the supplied migration policy. Native databases are inspect-only inputs and
// are never modified in place; migration uses a fresh Go-owned target.
func (p *Pool) BootstrapWithPolicy(ctx context.Context, policy BootstrapPolicy) error {
	return p.bootstrap(ctx, false, policy)
}

// RepairBootstrapWithPolicy is the isolated repair equivalent of
// BootstrapWithPolicy.
func (p *Pool) RepairBootstrapWithPolicy(ctx context.Context, policy BootstrapPolicy) error {
	return p.bootstrap(ctx, true, policy)
}

// InspectMigrationSource performs a read-only inspection suitable for a
// preflight Job. The fingerprint binds the native migration ledger and the
// storage schema shape (relations, columns, constraints, indexes and RLS
// policies) without reading tenant object data.
func (p *Pool) InspectMigrationSource(ctx context.Context) (MigrationSource, error) {
	if p == nil || p.pool == nil {
		return MigrationSource{}, fmt.Errorf("inspect migration source: PostgreSQL pool is not configured")
	}
	tx, err := p.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return MigrationSource{}, fmt.Errorf("start migration source inspection: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	source, err := inspectMigrationSource(ctx, tx)
	if err != nil {
		return MigrationSource{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return MigrationSource{}, fmt.Errorf("finish migration source inspection: %w", err)
	}
	return source, nil
}

type migrationSourceQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

// inspectMigrationSource must run on one transaction so every catalog query
// contributing to the fingerprint observes the same PostgreSQL snapshot.
func inspectMigrationSource(ctx context.Context, query migrationSourceQuerier) (MigrationSource, error) {
	source := MigrationSource{}
	var nativeMigrations, goMigrations bool
	if err := query.QueryRow(ctx, `
select
  to_regclass('storage.migrations') is not null,
  to_regclass('storage.admin_tenant_migrations') is not null,
  (select count(*)::int
   from pg_class c
   join pg_namespace n on n.oid=c.relnamespace
   where n.nspname='storage' and c.relkind in ('r','p','v','m','S','f')),
	  coalesce((select
     (select count(*) from pg_class c where c.relnamespace=n.oid and c.relkind in ('r','p','v','m','S','f')) +
     (select count(*) from pg_proc p where p.pronamespace=n.oid) +
     (select count(*) from pg_type t where t.typnamespace=n.oid and t.typrelid=0 and t.typtype in ('e','d'))
	   from pg_namespace n where n.nspname='storage'),0)::int,
	  to_regnamespace('storage') is not null,
	  to_regnamespace('pgboss_v10') is not null,
	  coalesce((select
	     (select count(*) from pg_class c where c.relnamespace=n.oid and c.relkind in ('r','p','v','m','S','f')) +
	     (select count(*) from pg_proc p where p.pronamespace=n.oid) +
	     (select count(*) from pg_type t where t.typnamespace=n.oid and t.typrelid=0 and t.typtype in ('e','d'))
	   from pg_namespace n where n.nspname='pgboss_v10'),0)::int,
	  (
    select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='public' and c.relname in (
      'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
      'iceberg_catalogs','iceberg_namespaces','iceberg_tables',
      'shard','shard_id_seq','shard_slots','shard_reservation',
      'event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
    )
  ) + (
    select count(*) from pg_proc p join pg_namespace n on n.oid=p.pronamespace
    where n.nspname='public' and p.proname in (
      'tenants_migration_generation_fence_trigger',
      'tenants_update_notify_trigger','tenants_delete_notify_trigger',
      'tenants_s3_credentials_update_notify_trigger','tenants_s3_credentials_delete_notify_trigger',
      'tenants_jwks_update_notify_trigger','tenants_jwks_delete_notify_trigger'
    )
	  ),
	  coalesce((select
	    exists(
	      select 1 from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
	      where acl.privilege_type='CREATE'
	        and acl.grantee not in (n.nspowner,(select datdba from pg_database where datname=current_database()))
	    ) or exists(
	      select 1 from pg_roles r
	      where not r.rolsuper
	        and r.oid<>(select datdba from pg_database where datname=current_database())
	        and r.rolname<>'pg_database_owner'
	        and has_schema_privilege(r.oid,n.oid,'CREATE')
	    )
	    from pg_namespace n where n.nspname='public'
	  ),true),
	  coalesce((select not (
	    n.nspowner=(select datdba from pg_database where datname=current_database())
	    or pg_get_userbyid(n.nspowner)='pg_database_owner'
	  ) from pg_namespace n where n.nspname='public'),true),
	  coalesce((select
	    n.nspowner<>(select datdba from pg_database where datname=current_database())
	    or exists(
	      select 1 from pg_roles r
	      where not r.rolsuper
	        and r.oid<>(select datdba from pg_database where datname=current_database())
	        and has_schema_privilege(r.oid,n.oid,'CREATE')
	    )
	    from pg_namespace n where n.nspname='storage'
	  ),false),
	  coalesce((select
	    n.nspowner<>(select datdba from pg_database where datname=current_database())
	    or exists(
	      select 1 from pg_roles r
	      where not r.rolsuper
	        and r.oid<>(select datdba from pg_database where datname=current_database())
	        and has_schema_privilege(r.oid,n.oid,'CREATE')
	    )
	    from pg_namespace n where n.nspname='pgboss_v10'
	  ),false),
	  exists(
	    select 1
	    from pg_class c join pg_namespace n on n.oid=c.relnamespace
	    where c.relkind in ('r','p','v','m','S','f')
	      and c.relowner<>(select datdba from pg_database where datname=current_database())
	      and (
	        n.nspname in ('storage','pgboss_v10')
	        or (n.nspname='public' and c.relname in (
	          'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
	          'iceberg_catalogs','iceberg_namespaces','iceberg_tables',
	          'shard','shard_id_seq','shard_slots','shard_reservation',
	          'event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
	        ))
	      )
	  ) or exists(
	    select 1
	    from pg_proc p join pg_namespace n on n.oid=p.pronamespace
	    where p.proowner<>(select datdba from pg_database where datname=current_database())
	      and (
	        n.nspname in ('storage','pgboss_v10')
	        or (n.nspname='public' and p.proname in (
	          'tenants_migration_generation_fence_trigger',
	          'tenants_update_notify_trigger','tenants_delete_notify_trigger',
	          'tenants_s3_credentials_update_notify_trigger','tenants_s3_credentials_delete_notify_trigger',
	          'tenants_jwks_update_notify_trigger','tenants_jwks_delete_notify_trigger'
	        ))
	      )
	  ) or exists(
	    select 1
	    from pg_type t join pg_namespace n on n.oid=t.typnamespace
	    where n.nspname in ('storage','pgboss_v10') and t.typtype in ('e','d')
	      and t.typowner<>(select datdba from pg_database where datname=current_database())
	  ),
	  exists(
	    select 1
	    from pg_class c
	    join pg_namespace n on n.oid=c.relnamespace
	    cross join lateral aclexplode(coalesce(c.relacl,acldefault(
	      (case when c.relkind='S' then 'S' else 'r' end)::"char",c.relowner
	    ))) acl
	    where acl.grantee<>c.relowner and (
	      (n.nspname='storage' and c.relname in (
	        'admin_tenants','admin_s3_credentials','admin_jwks','admin_tenant_migrations',
	        'admin_metrics_config','go_storage_database_identity','go_storage_migration_history',
	        's3_orphan_scan_snapshots','vector_physical_database_bindings','vector_index_deletions'
	      )) or (n.nspname='public' and c.relname in (
	        'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
	        'iceberg_catalogs','iceberg_namespaces','iceberg_tables','shard','shard_id_seq',
	        'shard_slots','shard_reservation','event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
	      ))
	    )
	  ) or exists(
	    select 1
	    from pg_class c
	    join pg_namespace n on n.oid=c.relnamespace
	    join pg_attribute a on a.attrelid=c.oid and a.attnum>0 and not a.attisdropped
	    cross join lateral aclexplode(a.attacl) acl
	    where acl.grantee<>c.relowner and (
	      (n.nspname='storage' and c.relname in (
	        'admin_tenants','admin_s3_credentials','admin_jwks','admin_tenant_migrations',
	        'admin_metrics_config','go_storage_database_identity','go_storage_migration_history',
	        's3_orphan_scan_snapshots','vector_physical_database_bindings','vector_index_deletions'
	      )) or (n.nspname='public' and c.relname in (
	        'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
	        'iceberg_catalogs','iceberg_namespaces','iceberg_tables','shard','shard_id_seq',
	        'shard_slots','shard_reservation','event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
	      ))
	    )
	  ) or exists(
	    select 1
	    from pg_proc p
	    join pg_namespace n on n.oid=p.pronamespace
	    cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
	    where acl.grantee<>p.proowner and (
	      (n.nspname='storage' and p.proname='admin_metrics_config_notify_trigger') or
	      (n.nspname='public' and p.proname in (
	        'tenants_migration_generation_fence_trigger',
	        'tenants_update_notify_trigger','tenants_delete_notify_trigger',
	        'tenants_s3_credentials_update_notify_trigger','tenants_s3_credentials_delete_notify_trigger',
	        'tenants_jwks_update_notify_trigger','tenants_jwks_delete_notify_trigger'
	      ))
	    )
	  ),
	  exists(
	    select 1 from pg_roles r
	    where r.rolname in ('anon','authenticated','service_role')
	      and (
	        r.rolcanlogin or r.rolsuper or r.rolinherit or r.rolcreatedb or
	        r.rolcreaterole or r.rolreplication or
	        (r.rolname='service_role' and not r.rolbypassrls) or
	        (r.rolname<>'service_role' and r.rolbypassrls) or
	        exists(select 1 from pg_auth_members m where m.member=r.oid)
	      )
	  )`).Scan(
		&nativeMigrations, &goMigrations, &source.StorageRelationCount, &source.StorageObjectCount,
		&source.StorageSchemaExists, &source.PgBossSchemaExists, &source.PgBossObjectCount,
		&source.ManagedPublicObjects, &source.UnsafePublicCreate, &source.UnsafePublicOwner,
		&source.UnsafeStorageSchema, &source.UnsafePgBossSchema, &source.UnsafeManagedOwners, &source.UnsafeManagedACLs, &source.UnsafeAppRoles,
	); err != nil {
		return MigrationSource{}, fmt.Errorf("inspect storage relations: %w", err)
	}

	var goVersion, goStatus *string
	if goMigrations {
		err := query.QueryRow(ctx, `
select version,status from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&goVersion, &goStatus)
		if err != nil && err != pgx.ErrNoRows {
			return MigrationSource{}, fmt.Errorf("inspect Go migration marker: %w", err)
		}
		if goVersion != nil {
			source.GoVersion = *goVersion
		}
		if goStatus != nil {
			source.GoStatus = *goStatus
		}
	}
	if nativeMigrations {
		rows, err := query.Query(ctx, `select id,name from storage.migrations order by id,name`)
		if err != nil {
			return MigrationSource{}, fmt.Errorf("inspect native migration ledger: %w", err)
		}
		for rows.Next() {
			var id int
			var name string
			if err := rows.Scan(&id, &name); err != nil {
				rows.Close()
				return MigrationSource{}, fmt.Errorf("inspect native migration row: %w", err)
			}
			source.NativeMigrationCount++
			latest := id
			source.NativeLatestID = &latest
			source.NativeLatestName = name
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return MigrationSource{}, fmt.Errorf("inspect native migration rows: %w", err)
		}
		rows.Close()
	}

	// A table named like the Go marker is not ownership proof. Bind it to the
	// Go migration audit ledger, and require the stable database identity for
	// the current generation. Native+Go hybrids are always unowned now that
	// native in-place conversion is categorically disabled.
	if goMigrations {
		var historyRelation, identityRelation string
		if err := query.QueryRow(ctx, `select
  coalesce(to_regclass('storage.go_storage_migration_history')::text,''),
  coalesce(to_regclass('storage.go_storage_database_identity')::text,'')`).Scan(&historyRelation, &identityRelation); err != nil {
			return MigrationSource{}, fmt.Errorf("inspect Go ownership relations: %w", err)
		}
		identityPresent := false
		if identityRelation != "" {
			if err := query.QueryRow(ctx, `select exists(select 1 from storage.go_storage_database_identity where singleton=true)`).Scan(&identityPresent); err != nil {
				return MigrationSource{}, fmt.Errorf("inspect Go database identity: %w", err)
			}
		}
		exactCompleted := false
		if historyRelation != "" {
			if source.GoVersion != "" {
				var err error
				exactCompleted, err = completedMigrationAuditExists(ctx, query, source.GoVersion)
				if err != nil {
					return MigrationSource{}, fmt.Errorf("inspect completed Go migration audit: %w", err)
				}
			}
			err := query.QueryRow(ctx, `select target_version,status,source_kind,coalesce(source_version,'')
from storage.go_storage_migration_history
order by updated_at desc,started_at desc,id desc
limit 1`).Scan(&source.GoPendingTarget, &source.GoPendingStatus, &source.GoPendingSourceKind, &source.GoPendingSourceVersion)
			if err != nil && err != pgx.ErrNoRows {
				return MigrationSource{}, fmt.Errorf("inspect pending Go migration audit: %w", err)
			}
		}
		pendingEdgeProven := migrationAuditSourceValid(source.GoPendingTarget, source.GoPendingSourceKind, source.GoPendingSourceVersion)
		if pendingEdgeProven && source.GoPendingSourceKind == string(MigrationSourceGo) {
			// An interrupted adjacent upgrade is recoverable only when the claimed
			// predecessor is independently backed by its own completed ownership
			// edge. The RUNNING/FAILED row is an attempt record, not proof that a
			// look-alike source ever legitimately reached v10.
			var err error
			pendingEdgeProven, err = completedMigrationAuditExists(ctx, query, source.GoPendingSourceVersion)
			if err != nil {
				return MigrationSource{}, fmt.Errorf("inspect completed Go pending predecessor: %w", err)
			}
		}
		if !pendingEdgeProven && source.GoVersion == "" &&
			migrationRepairAuditSourceValid(source.GoPendingTarget, source.GoPendingSourceKind, source.GoPendingSourceVersion) {
			var err error
			pendingEdgeProven, err = completedMigrationAuditExists(ctx, query, CurrentBootstrapVersion)
			if err != nil {
				return MigrationSource{}, fmt.Errorf("inspect completed Go repair prerequisite: %w", err)
			}
		}
		markerProven := identityPresent && source.GoVersion != "" && source.GoStatus == "COMPLETED" && exactCompleted
		pendingProven := identityPresent && source.GoPendingTarget == CurrentBootstrapVersion &&
			(source.GoPendingStatus == "RUNNING" || source.GoPendingStatus == "FAILED") &&
			pendingEdgeProven &&
			// A RUNNING row is useful recovery proof only while the current
			// marker is absent/non-complete. It must not make a forged current
			// COMPLETED marker pass without its own completed audit row.
			!(source.GoVersion == CurrentBootstrapVersion && source.GoStatus == "COMPLETED")
		source.GoOwnershipProven = !nativeMigrations && (markerProven || pendingProven)
	}

	switch {
	case source.UnsafeAppRoles || source.UnsafePublicCreate || source.UnsafePublicOwner ||
		source.UnsafeStorageSchema || source.UnsafePgBossSchema || source.UnsafeManagedOwners || source.UnsafeManagedACLs:
		source.GoOwnershipProven = false
		source.Kind = MigrationSourceUnknown
	case goMigrations && nativeMigrations:
		source.Kind = MigrationSourceUnknown
	case goMigrations && source.GoOwnershipProven:
		source.Kind = MigrationSourceGo
	case goMigrations:
		source.Kind = MigrationSourceUnknown
	case nativeMigrations:
		source.Kind = MigrationSourceNative
	case !source.StorageSchemaExists && !source.PgBossSchemaExists && source.ManagedPublicObjects == 0 && !source.UnsafePublicCreate:
		source.Kind = MigrationSourceEmpty
	default:
		source.Kind = MigrationSourceUnknown
	}

	digest := sha256.New()
	writeFingerprintPart(digest, "kind", string(source.Kind))
	if source.Kind == MigrationSourceGo {
		writeFingerprintPart(digest, "go-marker", source.GoVersion, source.GoStatus)
	}
	if err := fingerprintStorageSchema(ctx, query, digest, nativeMigrations); err != nil {
		return MigrationSource{}, err
	}
	source.Fingerprint = "sha256:" + hex.EncodeToString(digest.Sum(nil))
	return source, nil
}

func goBootstrapGeneration(target string) (int, bool) {
	const prefix = "go-storage-bootstrap-v"
	raw := strings.TrimPrefix(target, prefix)
	if raw == target || raw == "" {
		return 0, false
	}
	generation, err := strconv.Atoi(raw)
	if err != nil || generation < 1 || strconv.Itoa(generation) != raw {
		return 0, false
	}
	return generation, true
}

func previousGoBootstrapVersion(target string) (string, bool) {
	const prefix = "go-storage-bootstrap-v"
	generation, ok := goBootstrapGeneration(target)
	if !ok || generation < 2 {
		return "", false
	}
	return prefix + strconv.Itoa(generation-1), true
}

func completedMigrationAuditExists(ctx context.Context, query migrationSourceQuerier, target string) (bool, error) {
	if _, validTarget := goBootstrapGeneration(target); !validTarget {
		return false, nil
	}
	previousVersion, hasPreviousVersion := previousGoBootstrapVersion(target)
	var completed bool
	err := query.QueryRow(ctx, `select exists(
  select 1 from storage.go_storage_migration_history
  where target_version=$1 and status='COMPLETED' and completed_at is not null
    and (
      (source_kind=$2 and source_version is null) or
      ($3 and source_kind=$4 and source_version=$5)
    )
)`, target, string(MigrationSourceEmpty), hasPreviousVersion,
		string(MigrationSourceGo), previousVersion).Scan(&completed)
	return completed, err
}

func migrationAuditSourceValid(target, sourceKind, sourceVersion string) bool {
	if target != CurrentBootstrapVersion {
		return false
	}
	if _, ok := goBootstrapGeneration(target); !ok {
		return false
	}
	if sourceKind == string(MigrationSourceEmpty) {
		return sourceVersion == ""
	}
	previous, ok := previousGoBootstrapVersion(target)
	return ok && sourceKind == string(MigrationSourceGo) && sourceVersion == previous
}

func migrationRepairAuditSourceValid(target, sourceKind, sourceVersion string) bool {
	return target == CurrentBootstrapVersion &&
		sourceKind == string(MigrationSourceGo) &&
		sourceVersion == CurrentBootstrapVersion
}

func writeFingerprintPart(digest hash.Hash, values ...string) {
	for _, value := range values {
		_, _ = digest.Write([]byte(fmt.Sprintf("%d:", len(value))))
		_, _ = digest.Write([]byte(value))
	}
	_, _ = digest.Write([]byte{'\n'})
}

func fingerprintStorageSchema(ctx context.Context, query migrationSourceQuerier, digest hash.Hash, includeNativeLedger bool) error {
	queries := []struct {
		name  string
		query string
		cols  int
	}{
		{"relation", `
select c.relkind::text,c.relname,c.relrowsecurity::text,c.relforcerowsecurity::text,
       pg_get_userbyid(c.relowner),coalesce(c.relacl::text,'')
from pg_class c join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage' and c.relkind in ('r','p','v','m','S','f')
order by c.relkind,c.relname`, 6},
		{"column", `
select c.relname,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull::text,
       coalesce(pg_get_expr(d.adbin,d.adrelid),''),coalesce(a.attacl::text,'')
from pg_attribute a
join pg_class c on c.oid=a.attrelid
join pg_namespace n on n.oid=c.relnamespace
left join pg_attrdef d on d.adrelid=a.attrelid and d.adnum=a.attnum
where n.nspname='storage' and a.attnum>0 and not a.attisdropped
order by c.relname,a.attnum`, 6},
		{"constraint", `
select c.relname,con.conname,pg_get_constraintdef(con.oid,true)
from pg_constraint con
join pg_class c on c.oid=con.conrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage'
order by c.relname,con.conname`, 3},
		{"index", `
select t.relname,i.relname,pg_get_indexdef(i.oid)
from pg_index x
join pg_class i on i.oid=x.indexrelid
join pg_class t on t.oid=x.indrelid
join pg_namespace n on n.oid=t.relnamespace
where n.nspname='storage'
order by t.relname,i.relname`, 3},
		{"policy", `
select tablename,policyname,permissive::text,cmd,coalesce(array_to_string(roles,','),''),
       coalesce(qual,''),coalesce(with_check,'')
from pg_policies where schemaname='storage'
order by tablename,policyname`, 7},
		{"view", `
select c.relname,pg_get_viewdef(c.oid,true)
from pg_class c join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage' and c.relkind in ('v','m')
order by c.relname`, 2},
		{"routine", `
select p.oid::regprocedure::text,p.prokind::text,pg_get_userbyid(p.proowner),
       coalesce(p.proacl::text,''),pg_get_functiondef(p.oid)
from pg_proc p join pg_namespace n on n.oid=p.pronamespace
where n.nspname='storage' and p.prokind in ('f','p','w')
order by p.oid::regprocedure::text`, 5},
		{"trigger", `
select c.relname,t.tgname,t.tgenabled::text,pg_get_triggerdef(t.oid,true)
from pg_trigger t
join pg_class c on c.oid=t.tgrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage' and not t.tgisinternal
order by c.relname,t.tgname`, 4},
		{"enum", `
select t.typname,e.enumsortorder::text,e.enumlabel
from pg_type t join pg_namespace n on n.oid=t.typnamespace
join pg_enum e on e.enumtypid=t.oid
where n.nspname='storage'
order by t.typname,e.enumsortorder`, 3},
		{"domain", `
select t.typname,format_type(t.typbasetype,t.typtypmod),t.typnotnull::text,
       coalesce(pg_get_expr(t.typdefaultbin,0),t.typdefault,''),
       coalesce((select string_agg(pg_get_constraintdef(c.oid,true),E'\n' order by c.conname)
                 from pg_constraint c where c.contypid=t.oid),'')
from pg_type t join pg_namespace n on n.oid=t.typnamespace
where n.nspname='storage' and t.typtype='d'
order by t.typname`, 5},
		{"managed-schema", `
	select n.nspname,pg_get_userbyid(n.nspowner),coalesce(n.nspacl::text,'')
	from pg_namespace n where n.nspname in ('storage','pgboss_v10','public')
	order by n.nspname`, 3},
		{"application-role", `
	select rolname,rolsuper::text,rolinherit::text,rolcreaterole::text,
	       rolcreatedb::text,rolcanlogin::text,rolreplication::text,rolbypassrls::text
	from pg_roles where rolname in ('anon','authenticated','service_role')
	order by rolname`, 8},
		{"application-role-membership", `
	select member_role.rolname,parent_role.rolname,m.admin_option::text
	from pg_auth_members m
	join pg_roles member_role on member_role.oid=m.member
	join pg_roles parent_role on parent_role.oid=m.roleid
	where member_role.rolname in ('anon','authenticated','service_role')
	order by member_role.rolname,parent_role.rolname`, 3},
		{"pgboss-core-relation", `
	select c.relkind::text,c.relname,pg_get_userbyid(c.relowner),coalesce(c.relacl::text,'')
	from pg_class c join pg_namespace n on n.oid=c.relnamespace
	where n.nspname='pgboss_v10' and c.relname in (
	  'version','queue','schedule','subscription','job','archive','go_storage_queue_identity'
	)
	order by c.relkind,c.relname`, 4},
		{"pgboss-core-column", `
	select c.relname,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull::text,
	       coalesce(pg_get_expr(d.adbin,d.adrelid),''),coalesce(a.attacl::text,'')
	from pg_attribute a
	join pg_class c on c.oid=a.attrelid
	join pg_namespace n on n.oid=c.relnamespace
	left join pg_attrdef d on d.adrelid=a.attrelid and d.adnum=a.attnum
	where n.nspname='pgboss_v10' and a.attnum>0 and not a.attisdropped and c.relname in (
	  'version','queue','schedule','subscription','job','archive','go_storage_queue_identity'
	)
	order by c.relname,a.attnum`, 6},
		{"pgboss-core-routine", `
	select p.oid::regprocedure::text,p.prokind::text,pg_get_userbyid(p.proowner),
	       coalesce(p.proacl::text,''),pg_get_functiondef(p.oid)
	from pg_proc p join pg_namespace n on n.oid=p.pronamespace
	where n.nspname='pgboss_v10' and p.proname in ('create_queue','delete_queue')
	order by p.oid::regprocedure::text`, 5},
		{"pgboss-core-enum", `
	select t.typname,e.enumsortorder::text,e.enumlabel
	from pg_type t join pg_namespace n on n.oid=t.typnamespace
	join pg_enum e on e.enumtypid=t.oid
	where n.nspname='pgboss_v10' and t.typname='job_state'
	order by e.enumsortorder`, 3},
		{"extension", `
select e.extname,e.extversion,n.nspname
from pg_extension e join pg_namespace n on n.oid=e.extnamespace
order by e.extname`, 3},
		{"owned-public-relation", `
select c.relkind::text,c.relname,c.relrowsecurity::text,c.relforcerowsecurity::text,
       pg_get_userbyid(c.relowner),coalesce(c.relacl::text,'')
from pg_class c join pg_namespace n on n.oid=c.relnamespace
where n.nspname='public' and c.relname in (
  'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
  'iceberg_catalogs','iceberg_namespaces','iceberg_tables',
  'shard','shard_id_seq','shard_slots','shard_reservation',
  'event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
)
order by c.relkind,c.relname`, 6},
		{"owned-public-column", `
select c.relname,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull::text,
       coalesce(pg_get_expr(d.adbin,d.adrelid),''),coalesce(a.attacl::text,'')
from pg_attribute a
join pg_class c on c.oid=a.attrelid
join pg_namespace n on n.oid=c.relnamespace
left join pg_attrdef d on d.adrelid=a.attrelid and d.adnum=a.attnum
where n.nspname='public' and a.attnum>0 and not a.attisdropped and c.relname in (
  'tenants','tenants_s3_credentials','tenants_jwks','iceberg_catalogs',
  'iceberg_namespaces','iceberg_tables','shard','shard_slots',
  'shard_reservation','event_upgrades','go_legacy_event_upgrades'
)
order by c.relname,a.attnum`, 6},
		{"owned-public-constraint", `
select c.relname,con.conname,pg_get_constraintdef(con.oid,true)
from pg_constraint con
join pg_class c on c.oid=con.conrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='public' and c.relname in (
  'tenants','tenants_s3_credentials','tenants_jwks','iceberg_catalogs',
  'iceberg_namespaces','iceberg_tables','shard','shard_slots',
  'shard_reservation','event_upgrades','go_legacy_event_upgrades'
)
order by c.relname,con.conname`, 3},
		{"owned-public-index", `
select t.relname,i.relname,pg_get_indexdef(i.oid)
from pg_index x
join pg_class i on i.oid=x.indexrelid
join pg_class t on t.oid=x.indrelid
join pg_namespace n on n.oid=t.relnamespace
where n.nspname='public' and t.relname in (
  'tenants','tenants_s3_credentials','tenants_jwks','iceberg_catalogs',
  'iceberg_namespaces','iceberg_tables','shard','shard_slots',
  'shard_reservation','event_upgrades','go_legacy_event_upgrades'
)
order by t.relname,i.relname`, 3},
		{"owned-public-trigger", `
select c.relname,t.tgname,t.tgenabled::text,pg_get_triggerdef(t.oid,true)
from pg_trigger t
join pg_class c on c.oid=t.tgrelid
join pg_namespace n on n.oid=c.relnamespace
where n.nspname='public' and not t.tgisinternal and c.relname in (
  'tenants','tenants_s3_credentials','tenants_jwks'
)
order by c.relname,t.tgname`, 4},
		{"owned-public-routine", `
select p.oid::regprocedure::text,p.prokind::text,pg_get_userbyid(p.proowner),
       coalesce(p.proacl::text,''),pg_get_functiondef(p.oid)
from pg_proc p join pg_namespace n on n.oid=p.pronamespace
where n.nspname='public' and p.proname in (
  'tenants_migration_generation_fence_trigger',
  'tenants_update_notify_trigger','tenants_delete_notify_trigger',
  'tenants_s3_credentials_update_notify_trigger','tenants_s3_credentials_delete_notify_trigger',
  'tenants_jwks_update_notify_trigger','tenants_jwks_delete_notify_trigger'
)
order by p.oid::regprocedure::text`, 5},
	}
	if includeNativeLedger {
		queries = append(queries, struct {
			name  string
			query string
			cols  int
		}{"native-migration", `select id::text,name,hash,coalesce(executed_at::text,'') from storage.migrations order by id,name`, 4})
	}
	for _, item := range queries {
		rows, err := query.Query(ctx, item.query)
		if err != nil {
			return fmt.Errorf("fingerprint storage %s metadata: %w", item.name, err)
		}
		for rows.Next() {
			values := make([]string, item.cols+1)
			values[0] = item.name
			destinations := make([]any, item.cols)
			for i := range destinations {
				destinations[i] = &values[i+1]
			}
			if err := rows.Scan(destinations...); err != nil {
				rows.Close()
				return fmt.Errorf("scan storage %s metadata: %w", item.name, err)
			}
			writeFingerprintPart(digest, values...)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return fmt.Errorf("read storage %s metadata: %w", item.name, err)
		}
		rows.Close()
	}
	return nil
}

func validateBootstrapSource(source MigrationSource, policy BootstrapPolicy) error {
	switch source.Kind {
	case MigrationSourceEmpty:
		return nil
	case MigrationSourceUnknown:
		return unsafeMigrationSourceError("refusing to modify an unowned storage schema (fingerprint %s); use a fresh Go-owned database", source.Fingerprint)
	case MigrationSourceNative:
		return unsafeMigrationSourceError("in-place migration of a native Supabase Storage database is disabled; use inspect-only mode and migrate into a fresh Go-owned database")
	case MigrationSourceGo:
		if !source.GoOwnershipProven {
			return unsafeMigrationSourceError("refusing to modify a Go-like storage schema without a completed ownership audit")
		}
		// Never silently skip schema generations. This binary knows only the
		// immediately preceding v10 -> v11 edge (plus recovery of its own v11
		// attempt). Older markers need the corresponding intermediate image or
		// an export into a fresh Go-owned database.
		resumableCurrent := source.GoPendingTarget == CurrentBootstrapVersion &&
			(source.GoPendingStatus == "RUNNING" || source.GoPendingStatus == "FAILED") &&
			(source.GoPendingSourceKind == string(MigrationSourceGo) || source.GoPendingSourceKind == string(MigrationSourceEmpty))
		if source.GoVersion != CurrentBootstrapVersion && source.GoVersion != previousBootstrapVersion && !(source.GoVersion == "" && resumableCurrent) {
			return unsafeMigrationSourceError("unsupported Go storage schema version %q; this binary only upgrades %q to %q", source.GoVersion, previousBootstrapVersion, CurrentBootstrapVersion)
		}
		if source.GoVersion == previousBootstrapVersion && source.GoStatus != "COMPLETED" {
			return unsafeMigrationSourceError("unsupported Go storage schema version %q with status %q", source.GoVersion, source.GoStatus)
		}
		if !policy.RequireExactSource && !policy.RequireRecoveryPoint {
			return nil
		}
	}

	if policy.RequireExactSource {
		expected := strings.TrimSpace(policy.ExpectedSourceFingerprint)
		if expected == "" || !fingerprintsEqual(expected, source.Fingerprint) {
			return unsafeMigrationSourceError("migration source fingerprint mismatch: found %s", source.Fingerprint)
		}
	}
	if policy.RequireExactSource || policy.RequireRecoveryPoint {
		if strings.TrimSpace(policy.BackupReference) == "" {
			return unsafeMigrationSourceError("DB_MIGRATION_BACKUP_REFERENCE is required for a non-empty schema migration")
		}
		if !policy.AcknowledgeNoBinaryRollback {
			return unsafeMigrationSourceError("DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK=true is required: schema %s cannot be assumed compatible with an older image", CurrentBootstrapVersion)
		}
	}
	return nil
}

func migrationSourceVersion(source MigrationSource) string {
	if source.GoVersion != "" {
		return source.GoVersion
	}
	if source.NativeLatestID != nil {
		return fmt.Sprintf("%d:%s", *source.NativeLatestID, source.NativeLatestName)
	}
	return ""
}

func recordMigrationAttemptTx(ctx context.Context, tx pgx.Tx, source MigrationSource, policy BootstrapPolicy) (string, error) {
	fingerprint := source.Fingerprint
	if expected := strings.TrimSpace(policy.ExpectedSourceFingerprint); expected != "" {
		fingerprint = expected
	}
	var id string
	err := tx.QueryRow(ctx, `
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,backup_reference,status
) values($1,$2,nullif($3,''),$4,nullif($5,''),'RUNNING')
on conflict(source_fingerprint,target_version) do update
set source_kind=excluded.source_kind,source_version=excluded.source_version,
    backup_reference=excluded.backup_reference,status='RUNNING',error=null,
    started_at=now(),updated_at=now(),completed_at=null
returning id::text`, source.Kind, fingerprint, migrationSourceVersion(source),
		CurrentBootstrapVersion, strings.TrimSpace(policy.BackupReference)).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("record storage migration attempt: %w", err)
	}
	return id, nil
}

// recordExistingMigrationAttempt persists RUNNING before any queue/schema work
// when the Go-owned audit table already exists. A brand-new database cannot
// record externally yet; its first audit row is created atomically with the
// bootstrap schema instead.
func (p *Pool) recordExistingMigrationAttempt(ctx context.Context, source MigrationSource, policy BootstrapPolicy) (string, error) {
	if source.Kind != MigrationSourceGo {
		return "", nil
	}
	var available bool
	if err := p.pool.QueryRow(ctx, `select to_regclass('storage.go_storage_migration_history') is not null`).Scan(&available); err != nil {
		return "", fmt.Errorf("check storage migration audit table: %w", err)
	}
	if !available {
		return "", nil
	}
	var id string
	if err := p.Super(ctx, func(tx pgx.Tx) error {
		var err error
		id, err = recordMigrationAttemptTx(ctx, tx, source, policy)
		return err
	}); err != nil {
		return "", err
	}
	return id, nil
}

func (p *Pool) markMigrationAttemptFailed(id string, migrationErr error) {
	if strings.TrimSpace(id) == "" || p == nil || p.pool == nil || migrationErr == nil {
		return
	}
	message := strings.ReplaceAll(strings.ToValidUTF8(migrationErr.Error(), "?"), "\x00", "")
	if len(message) > 2048 {
		message = message[:2048]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = p.pool.Exec(ctx, `
update storage.go_storage_migration_history
set status='FAILED',error=$2,updated_at=now()
where id=$1::uuid and status='RUNNING'`, id, message)
}

func fingerprintsEqual(left, right string) bool {
	left = strings.ToLower(strings.TrimSpace(left))
	right = strings.ToLower(strings.TrimSpace(right))
	if len(left) != len(right) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(left), []byte(right)) == 1
}

// StorageDatabaseIdentity returns the stable identity created by the Go
// bootstrap. It is deliberately separate from the version marker: the latter
// is replaced while an upgrade is in progress, whereas this value must remain
// unchanged for the lifetime of the database.
func (p *Pool) StorageDatabaseIdentity(ctx context.Context) (string, error) {
	if p == nil || p.pool == nil {
		return "", fmt.Errorf("read storage database identity: PostgreSQL pool is not configured")
	}
	var identity string
	if err := p.pool.QueryRow(ctx, `
select id::text from storage.go_storage_database_identity where singleton=true`).Scan(&identity); err != nil {
		return "", fmt.Errorf("read storage database identity: %w", err)
	}
	if strings.TrimSpace(identity) == "" {
		return "", fmt.Errorf("read storage database identity: empty identity")
	}
	return identity, nil
}

// VerifySameStorageDatabaseTarget proves that two connection paths currently
// reach the same logical database on the same live PostgreSQL cluster. The
// stable UUID distinguishes databases within one cluster; database name plus
// a transaction-scoped advisory-lock challenge distinguishes a restored clone
// that inherited the UUID on another cluster. No durable challenge row or
// session lock is left behind, so transaction-mode poolers are safe.
func VerifySameStorageDatabaseTarget(ctx context.Context, direct, runtime *Pool) error {
	if direct == nil || direct.pool == nil || runtime == nil || runtime.pool == nil {
		return fmt.Errorf("tenant database target is not configured")
	}
	directIdentity, err := direct.StorageDatabaseIdentity(ctx)
	if err != nil {
		return err
	}
	runtimeIdentity, err := runtime.StorageDatabaseIdentity(ctx)
	if err != nil {
		return err
	}
	if directIdentity != runtimeIdentity {
		return fmt.Errorf("tenant databasePoolUrl does not resolve to the databaseUrl target")
	}
	var directName, runtimeName string
	if err := direct.pool.QueryRow(ctx, `select current_database()`).Scan(&directName); err != nil {
		return fmt.Errorf("read tenant migration database name: %w", err)
	}
	if err := runtime.pool.QueryRow(ctx, `select current_database()`).Scan(&runtimeName); err != nil {
		return fmt.Errorf("read tenant runtime database name: %w", err)
	}
	if directName != runtimeName {
		return fmt.Errorf("tenant databasePoolUrl does not resolve to the databaseUrl target")
	}
	if direct == runtime {
		return nil
	}

	var randomKey [8]byte
	if _, err := rand.Read(randomKey[:]); err != nil {
		return fmt.Errorf("create tenant database identity challenge: %w", err)
	}
	lockKey := int64(binary.BigEndian.Uint64(randomKey[:]))
	directTx, err := direct.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("start tenant database identity challenge: %w", err)
	}
	defer func() { _ = directTx.Rollback(context.Background()) }()
	if _, err := directTx.Exec(ctx, `select pg_advisory_xact_lock($1)`, lockKey); err != nil {
		return fmt.Errorf("lock tenant database identity challenge: %w", err)
	}
	runtimeTx, err := runtime.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("start tenant runtime identity challenge: %w", err)
	}
	defer func() { _ = runtimeTx.Rollback(context.Background()) }()
	var acquired bool
	if err := runtimeTx.QueryRow(ctx, `select pg_try_advisory_xact_lock($1)`, lockKey).Scan(&acquired); err != nil {
		return fmt.Errorf("check tenant database identity challenge: %w", err)
	}
	if acquired {
		return fmt.Errorf("tenant databasePoolUrl does not resolve to the live databaseUrl cluster")
	}
	return nil
}
