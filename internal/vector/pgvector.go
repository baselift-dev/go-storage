package vector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Ready validates the selected vector provider before listeners open. DDL is
// intentionally gated separately from the main Storage bootstrap: operators
// can provision the extension/schema out of band. The runtime still needs
// USAGE/CREATE on storage_vectors because index lifecycle creates and drops
// physical halfvec tables and HNSW indexes.
func (s *Service) Ready(ctx context.Context) error {
	if s == nil || s.db == nil {
		return fmt.Errorf("%w: PostgreSQL is not configured", ErrBackendUnavailable)
	}
	switch s.backend {
	case BackendJSONB:
		return s.db.Ping(ctx)
	case BackendS3:
		if err := s.checkS3Configuration(); err != nil {
			return err
		}
		if err := s.db.Ping(ctx); err != nil {
			return err
		}
		if s.multiTenant {
			if err := s.coordinationDB.Ping(ctx); err != nil {
				return fmt.Errorf("%w: S3 Vectors shard coordination database is unavailable: %v", ErrBackendUnavailable, err)
			}
			if err := s.ensureS3Shards(ctx); err != nil {
				return fmt.Errorf("%w: %v", ErrBackendUnavailable, err)
			}
		}
		return nil
	case BackendPGVector:
	default:
		return fmt.Errorf("%w: unsupported provider %q", ErrBackendUnavailable, s.backend)
	}
	if s.vectorDB == nil {
		return fmt.Errorf("%w: pgvector physical database is not configured", ErrBackendUnavailable)
	}
	if err := s.db.Ping(ctx); err != nil {
		return fmt.Errorf("%w: Vector metadata database is unavailable: %w", ErrBackendUnavailable, err)
	}
	if err := s.vectorDB.Ping(ctx); err != nil {
		return fmt.Errorf("%w: pgvector physical database is unavailable: %w", ErrBackendUnavailable, err)
	}
	if err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var ready bool
		if err := tx.QueryRow(ctx, `select
			to_regclass('public.shard') is not null and
			to_regclass('public.shard_slots') is not null and
			to_regclass('public.shard_reservation') is not null`).Scan(&ready); err != nil {
			return err
		}
		if !ready {
			return errors.New("shard reservation tables are missing; run the Storage database bootstrap")
		}
		return nil
	}); err != nil {
		return fmt.Errorf("%w: inspect Vector metadata database: %w", ErrBackendUnavailable, err)
	}

	var persistedPhysicalDatabase pgVectorPhysicalDatabaseReference
	var physicalDatabaseBound bool
	if err := s.db.Super(ctx, func(tx pgx.Tx) error {
		binding, found, err := loadPGVectorPhysicalDatabaseBindingTx(ctx, tx, s.tenantID)
		if err != nil {
			return err
		}
		physicalDatabaseBound = found
		if found {
			persistedPhysicalDatabase = binding.pgVectorPhysicalDatabaseReference
		}
		return nil
	}); err != nil {
		return fmt.Errorf("%w: inspect pgvector physical database binding: %w", ErrBackendUnavailable, err)
	}
	runReadyPhysicalTx := func(fn func(pgx.Tx) error) error {
		if physicalDatabaseBound {
			return s.runBoundPGVectorPhysicalTx(ctx, persistedPhysicalDatabase, fn)
		}
		// A fresh v11 tenant has no binding yet. Its first physical migration and
		// exact-shape adoption establish the reference below; once present every
		// subsequent checkout is identity fenced before any DDL or inspection.
		return s.runPGVectorPhysicalTx(ctx, fn)
	}

	if s.autoMigrate {
		physicalDatabaseID := uuid.NewString()
		if err := runReadyPhysicalTx(func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:storage-vectors-bootstrap',0))`); err != nil {
				return fmt.Errorf("lock storage_vectors bootstrap: %w", err)
			}
			if _, err := tx.Exec(ctx, `create extension if not exists vector with schema public`); err != nil {
				return fmt.Errorf("install vector extension: %w", err)
			}
			if _, err := tx.Exec(ctx, `
do $vector_schema$
declare database_owner name;
begin
  select pg_get_userbyid(datdba) into database_owner
  from pg_database where datname=current_database();
  if to_regnamespace('storage_vectors') is null then
    execute format('create schema storage_vectors authorization %I',database_owner);
  end if;
end
$vector_schema$`); err != nil {
				return fmt.Errorf("create storage_vectors schema: %w", err)
			}
			if _, err := tx.Exec(ctx, `revoke create on schema storage_vectors from public`); err != nil {
				return fmt.Errorf("revoke public CREATE on storage_vectors schema: %w", err)
			}
			var identityExists bool
			if err := tx.QueryRow(ctx, `select to_regclass('storage_vectors.go_storage_database_identity') is not null`).Scan(&identityExists); err != nil {
				return fmt.Errorf("inspect pgvector database identity relation: %w", err)
			}
			if !identityExists {
				if _, err := tx.Exec(ctx, `
create table storage_vectors.go_storage_database_identity (
  singleton boolean not null default true,
  id uuid not null,
  created_at timestamptz not null default now(),
  primary key(singleton),
  check(singleton)
)`); err != nil {
					return fmt.Errorf("create pgvector database identity: %w", err)
				}
				if _, err := tx.Exec(ctx, `insert into storage_vectors.go_storage_database_identity(singleton,id) values(true,$1)`, physicalDatabaseID); err != nil {
					return fmt.Errorf("initialize pgvector database identity: %w", err)
				}
				var databaseOwner string
				if err := tx.QueryRow(ctx, `select pg_get_userbyid(datdba) from pg_database where datname=current_database()`).Scan(&databaseOwner); err != nil {
					return fmt.Errorf("inspect pgvector database owner: %w", err)
				}
				if _, err := tx.Exec(ctx, "alter table storage_vectors.go_storage_database_identity owner to "+pgx.Identifier{databaseOwner}.Sanitize()); err != nil {
					return fmt.Errorf("assign pgvector database identity owner: %w", err)
				}
			}
			if _, err := tx.Exec(ctx, `revoke all on storage_vectors.go_storage_database_identity from public`); err != nil {
				return fmt.Errorf("revoke public access to pgvector database identity: %w", err)
			}
			if !physicalDatabaseBound {
				current, err := pgVectorPhysicalDatabaseReferenceTx(ctx, tx)
				if err != nil {
					return err
				}
				persistedPhysicalDatabase = current
				physicalDatabaseBound = true
			}
			return nil
		}); err != nil {
			return fmt.Errorf("%w: %w", ErrBackendUnavailable, err)
		}
	}

	if err := runReadyPhysicalTx(func(tx pgx.Tx) error {
		var version string
		if err := tx.QueryRow(ctx, `select extversion from pg_extension where extname='vector'`).Scan(&version); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: pgvector extension is not installed (set VECTOR_STORE_MIGRATIONS_ENABLED=true or provision it out of band)", ErrBackendUnavailable)
			}
			return err
		}
		if !versionAtLeast(version, 0, 7) {
			return fmt.Errorf("%w: pgvector %s is too old; halfvec requires 0.7 or newer", ErrBackendUnavailable, version)
		}
		if _, err := pgVectorPhysicalDatabaseIdentityTx(ctx, tx); err != nil {
			return err
		}
		var schemaReady, halfvecReady bool
		var schemaOwnedByDatabase, schemaCreateACLIsPrivate, physicalOwnershipValid, physicalACLIsPrivate bool
		if err := tx.QueryRow(ctx, `select
			to_regnamespace('storage_vectors') is not null,
			to_regtype('public.halfvec') is not null,
			coalesce((
			  select n.nspowner=d.datdba
			  from pg_namespace n cross join pg_database d
			  where n.nspname='storage_vectors' and d.datname=current_database()
			),false),
			coalesce((
			  select not exists (
			    select 1
			    from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
			    where acl.privilege_type='CREATE' and acl.grantee<>n.nspowner
			  ) from pg_namespace n where n.nspname='storage_vectors'
			),false),
			coalesce((
			  select not exists (
			    select 1 from pg_class c
			    where c.relnamespace=n.oid and c.relkind in ('r','p') and c.relowner<>d.datdba
			  )
			  from pg_namespace n cross join pg_database d
			  where n.nspname='storage_vectors' and d.datname=current_database()
			),false),
			coalesce((
			  select not exists (
			    select 1
			    from pg_class c
			    cross join lateral aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
			    where c.relnamespace=n.oid and c.relkind in ('r','p') and acl.grantee<>c.relowner
			  ) from pg_namespace n where n.nspname='storage_vectors'
			),false)`).
			Scan(&schemaReady, &halfvecReady, &schemaOwnedByDatabase,
				&schemaCreateACLIsPrivate, &physicalOwnershipValid, &physicalACLIsPrivate); err != nil {
			return err
		}
		if !schemaReady || !halfvecReady {
			return fmt.Errorf("%w: pgvector schema/type initialization is incomplete", ErrBackendUnavailable)
		}
		if !schemaOwnedByDatabase {
			return fmt.Errorf("%w: storage_vectors schema must be owned by the current database owner", ErrBackendUnavailable)
		}
		if !schemaCreateACLIsPrivate {
			return fmt.Errorf("%w: storage_vectors schema grants CREATE to a non-owner role", ErrBackendUnavailable)
		}
		if !physicalOwnershipValid {
			return fmt.Errorf("%w: every storage_vectors physical table must be owned by the current database owner", ErrBackendUnavailable)
		}
		if !physicalACLIsPrivate {
			return fmt.Errorf("%w: storage_vectors physical tables grant privileges to a non-owner role", ErrBackendUnavailable)
		}
		if !physicalDatabaseBound {
			current, err := pgVectorPhysicalDatabaseReferenceTx(ctx, tx)
			if err != nil {
				return err
			}
			persistedPhysicalDatabase = current
			physicalDatabaseBound = true
		}
		return nil
	}); err != nil {
		return err
	}
	if err := s.ensurePGVectorPhysicalDatabaseBinding(ctx, persistedPhysicalDatabase); err != nil {
		return fmt.Errorf("%w: verify pgvector physical database binding: %w", ErrBackendUnavailable, err)
	}
	if err := s.reconcilePGVectorDeletions(ctx, ""); err != nil {
		return fmt.Errorf("%w: recover interrupted pgvector deletion: %w", ErrBackendUnavailable, err)
	}
	return s.rejectLegacyPGVectorPhysicalIndexes(ctx)
}

func (s *Service) backendError() error {
	if s.backend == BackendS3 {
		return s.checkS3Configuration()
	}
	if s.backend != BackendPGVector && s.backend != BackendJSONB {
		return fmt.Errorf("%w: unsupported provider %q", ErrBackendUnavailable, s.backend)
	}
	return nil
}

func versionAtLeast(version string, wantMajor, wantMinor int) bool {
	parts := strings.SplitN(version, ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, majorErr := strconv.Atoi(parts[0])
	minorDigits := strings.TrimLeftFunc(parts[1], func(r rune) bool { return r < '0' || r > '9' })
	minorEnd := 0
	for minorEnd < len(minorDigits) && minorDigits[minorEnd] >= '0' && minorDigits[minorEnd] <= '9' {
		minorEnd++
	}
	if minorEnd == 0 {
		return false
	}
	minor, minorErr := strconv.Atoi(minorDigits[:minorEnd])
	return majorErr == nil && minorErr == nil && (major > wantMajor || major == wantMajor && minor >= wantMinor)
}

// pgVectorPhysicalDatabaseIdentityTx returns the immutable identity of the
// database that owns physical vector relations. The catalog checks are kept in
// the same transaction as every destructive generation check, so a connection
// accidentally pointed at a different (even validly initialized) database can
// never turn an unrelated coincident relation OID into authority to DROP.
func pgVectorPhysicalDatabaseIdentityTx(ctx context.Context, tx pgx.Tx) (string, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `select to_regclass('storage_vectors.go_storage_database_identity') is not null`).Scan(&exists); err != nil {
		return "", fmt.Errorf("%w: inspect pgvector database identity relation: %w", ErrBackendUnavailable, err)
	}
	if !exists {
		return "", fmt.Errorf("%w: pgvector database identity is missing", ErrBackendUnavailable)
	}

	var ordinaryTable, ownedByDatabase, privateACL, exactColumns, exactConstraints, singletonRow bool
	var identity string
	err := tx.QueryRow(ctx, `
select
  c.relkind='r',
  c.relowner=d.datdba,
  not exists (
    select 1
    from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
    where acl.grantee<>c.relowner
  ),
  (select count(*)=3
      and count(*) filter(where a.attname='singleton' and format_type(a.atttypid,a.atttypmod)='boolean' and a.attnotnull)=1
      and count(*) filter(where a.attname='id' and format_type(a.atttypid,a.atttypmod)='uuid' and a.attnotnull)=1
      and count(*) filter(where a.attname='created_at' and format_type(a.atttypid,a.atttypmod)='timestamp with time zone' and a.attnotnull)=1
   from pg_attribute a where a.attrelid=c.oid and a.attnum>0 and not a.attisdropped),
  (select count(*)=2
      and count(*) filter(where x.contype='p' and x.convalidated and pg_get_constraintdef(x.oid,true)='PRIMARY KEY (singleton)')=1
      and count(*) filter(where x.contype='c' and x.convalidated and pg_get_constraintdef(x.oid,true)='CHECK (singleton)')=1
   from pg_constraint x where x.conrelid=c.oid),
  (select count(*)=1 and count(*) filter(where singleton and id is not null)=1
   from storage_vectors.go_storage_database_identity),
  coalesce((select max(id::text) from storage_vectors.go_storage_database_identity where singleton),'')
from pg_class c
join pg_namespace n on n.oid=c.relnamespace
cross join pg_database d
where n.nspname='storage_vectors' and c.relname='go_storage_database_identity'
  and d.datname=current_database()`).Scan(
		&ordinaryTable, &ownedByDatabase, &privateACL, &exactColumns,
		&exactConstraints, &singletonRow, &identity,
	)
	if err != nil {
		return "", fmt.Errorf("%w: inspect pgvector database identity: %w", ErrBackendUnavailable, err)
	}
	if !ordinaryTable || !exactColumns || !exactConstraints {
		return "", fmt.Errorf("%w: pgvector database identity relation has an incompatible shape", ErrBackendUnavailable)
	}
	if !ownedByDatabase {
		return "", fmt.Errorf("%w: pgvector database identity must be owned by the current database owner", ErrBackendUnavailable)
	}
	if !privateACL {
		return "", fmt.Errorf("%w: pgvector database identity grants privileges to a non-owner role", ErrBackendUnavailable)
	}
	if !singletonRow || strings.TrimSpace(identity) == "" {
		return "", fmt.Errorf("%w: pgvector database identity must contain exactly one singleton row", ErrBackendUnavailable)
	}
	return identity, nil
}

func pgVectorPhysicalDatabaseNameTx(ctx context.Context, tx pgx.Tx) (string, error) {
	var name string
	if err := tx.QueryRow(ctx, `select current_database()`).Scan(&name); err != nil {
		return "", fmt.Errorf("%w: inspect pgvector physical database name: %w", ErrBackendUnavailable, err)
	}
	if strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("%w: pgvector physical database name is empty", ErrBackendUnavailable)
	}
	return name, nil
}

func verifyPGVectorDeletionDatabaseIdentityTx(ctx context.Context, tx pgx.Tx, expectedID, expectedName string) error {
	identity, err := pgVectorPhysicalDatabaseIdentityTx(ctx, tx)
	if err != nil {
		return err
	}
	databaseName, err := pgVectorPhysicalDatabaseNameTx(ctx, tx)
	if err != nil {
		return err
	}
	if strings.TrimSpace(expectedID) == "" || strings.TrimSpace(expectedName) == "" ||
		identity != expectedID || databaseName != expectedName {
		return fmt.Errorf("%w: pgvector deletion intent belongs to a different physical database", ErrBackendUnavailable)
	}
	return nil
}

type pgVectorPhysicalDatabaseReference struct {
	ID   string
	Name string
}

type pgVectorPhysicalDatabaseBinding struct {
	TenantID string
	pgVectorPhysicalDatabaseReference
}

func pgVectorPhysicalDatabaseReferenceTx(ctx context.Context, tx pgx.Tx) (pgVectorPhysicalDatabaseReference, error) {
	identity, err := pgVectorPhysicalDatabaseIdentityTx(ctx, tx)
	if err != nil {
		return pgVectorPhysicalDatabaseReference{}, err
	}
	databaseName, err := pgVectorPhysicalDatabaseNameTx(ctx, tx)
	if err != nil {
		return pgVectorPhysicalDatabaseReference{}, err
	}
	return pgVectorPhysicalDatabaseReference{ID: identity, Name: databaseName}, nil
}

func samePGVectorPhysicalDatabase(left, right pgVectorPhysicalDatabaseReference) bool {
	return strings.TrimSpace(left.ID) != "" && strings.TrimSpace(left.Name) != "" &&
		left.ID == right.ID && left.Name == right.Name
}

func verifyPGVectorPhysicalDatabaseReferenceTx(
	ctx context.Context,
	tx pgx.Tx,
	expected pgVectorPhysicalDatabaseReference,
) error {
	current, err := pgVectorPhysicalDatabaseReferenceTx(ctx, tx)
	if err != nil {
		return err
	}
	if !samePGVectorPhysicalDatabase(expected, current) {
		return fmt.Errorf("%w: configured pgvector physical database differs from the persisted tenant binding", ErrBackendUnavailable)
	}
	return nil
}

func loadPGVectorPhysicalDatabaseBindingTx(ctx context.Context, tx pgx.Tx, tenantID string) (pgVectorPhysicalDatabaseBinding, bool, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `select to_regclass('storage.vector_physical_database_bindings') is not null`).Scan(&exists); err != nil {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: inspect pgvector physical database binding relation: %w", ErrBackendUnavailable, err)
	}
	if !exists {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding relation is missing; run storage-migrate", ErrBackendUnavailable)
	}

	var ordinaryTable, ownedByDatabase, privateACL, rlsEnabled, exactColumns, exactConstraints bool
	if err := tx.QueryRow(ctx, `
select
  c.relkind='r',c.relowner=d.datdba,
  not exists (
    select 1 from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
    where acl.grantee<>c.relowner
  ),
  c.relrowsecurity,
  (select count(*)=5
      and count(*) filter(where a.attname='tenant_id' and format_type(a.atttypid,a.atttypmod)='text' and a.attnotnull)=1
      and count(*) filter(where a.attname='physical_database_id' and format_type(a.atttypid,a.atttypmod)='uuid' and a.attnotnull)=1
      and count(*) filter(where a.attname='physical_database_name' and format_type(a.atttypid,a.atttypmod)='text' and a.attnotnull)=1
      and count(*) filter(where a.attname='created_at' and format_type(a.atttypid,a.atttypmod)='timestamp with time zone' and a.attnotnull)=1
      and count(*) filter(where a.attname='updated_at' and format_type(a.atttypid,a.atttypmod)='timestamp with time zone' and a.attnotnull)=1
   from pg_attribute a where a.attrelid=c.oid and a.attnum>0 and not a.attisdropped),
  (select count(*)=1
      and count(*) filter(where x.contype='p' and x.convalidated and pg_get_constraintdef(x.oid,true)='PRIMARY KEY (tenant_id)')=1
   from pg_constraint x where x.conrelid=c.oid)
from pg_class c
join pg_namespace n on n.oid=c.relnamespace
cross join pg_database d
where n.nspname='storage' and c.relname='vector_physical_database_bindings'
  and d.datname=current_database()`).Scan(
		&ordinaryTable, &ownedByDatabase, &privateACL, &rlsEnabled, &exactColumns, &exactConstraints,
	); err != nil {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: inspect pgvector physical database binding: %w", ErrBackendUnavailable, err)
	}
	if !ordinaryTable || !exactColumns || !exactConstraints {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding relation has an incompatible shape", ErrBackendUnavailable)
	}
	if !ownedByDatabase {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding must be owned by the metadata database owner", ErrBackendUnavailable)
	}
	if !privateACL {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding grants privileges to a non-owner role", ErrBackendUnavailable)
	}
	if !rlsEnabled {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding must have row level security enabled", ErrBackendUnavailable)
	}

	binding := pgVectorPhysicalDatabaseBinding{TenantID: tenantID}
	err := tx.QueryRow(ctx, `
select physical_database_id::text,physical_database_name
from storage.vector_physical_database_bindings where tenant_id=$1`, tenantID).Scan(&binding.ID, &binding.Name)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgVectorPhysicalDatabaseBinding{}, false, nil
	}
	if err != nil {
		return pgVectorPhysicalDatabaseBinding{}, false, err
	}
	if strings.TrimSpace(binding.ID) == "" || strings.TrimSpace(binding.Name) == "" {
		return pgVectorPhysicalDatabaseBinding{}, false, fmt.Errorf("%w: pgvector physical database binding is empty", ErrBackendUnavailable)
	}
	return binding, true, nil
}

func lockPGVectorPhysicalDatabaseBindingTx(ctx context.Context, tx pgx.Tx, tenantID string) error {
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:pgvector-database-binding:"+tenantID)
	return err
}

func (s *Service) withPGVectorPhysicalDatabaseTx(ctx context.Context, metadataTx pgx.Tx, fn func(pgx.Tx) error) error {
	if s.vectorDB == s.db {
		return fn(metadataTx)
	}
	return s.runPGVectorPhysicalTx(ctx, fn)
}

func (s *Service) requiredPGVectorPhysicalDatabaseBindingTx(
	ctx context.Context,
	metadataTx pgx.Tx,
) (pgVectorPhysicalDatabaseReference, error) {
	binding, found, err := loadPGVectorPhysicalDatabaseBindingTx(ctx, metadataTx, s.tenantID)
	if err != nil {
		return pgVectorPhysicalDatabaseReference{}, err
	}
	if !found {
		return pgVectorPhysicalDatabaseReference{}, fmt.Errorf("%w: pgvector physical database binding is missing; call Ready before serving requests", ErrBackendUnavailable)
	}
	return binding.pgVectorPhysicalDatabaseReference, nil
}

func (s *Service) verifyPGVectorPhysicalDatabaseBindingTx(ctx context.Context, metadataTx pgx.Tx) error {
	expected, err := s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, metadataTx)
	if err != nil {
		return err
	}
	return s.withPGVectorPhysicalDatabaseTx(ctx, metadataTx, func(physicalTx pgx.Tx) error {
		return verifyPGVectorPhysicalDatabaseReferenceTx(ctx, physicalTx, expected)
	})
}

func (s *Service) ensurePGVectorPhysicalDatabaseBinding(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
) error {
	type logicalIndex struct {
		Index
	}
	return s.runPGVectorMetadataTx(ctx, func(metadataTx pgx.Tx) error {
		if err := lockPGVectorPhysicalDatabaseBindingTx(ctx, metadataTx, s.tenantID); err != nil {
			return err
		}
		binding, found, err := loadPGVectorPhysicalDatabaseBindingTx(ctx, metadataTx, s.tenantID)
		if err != nil {
			return err
		}

		indexes := make([]logicalIndex, 0)
		if !found {
			rows, err := metadataTx.Query(ctx, `
select bucket_id,name,data_type,dimension,distance_metric,
       coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb)
from storage.vector_indexes
order by bucket_id,name
limit 10001`)
			if err != nil {
				return err
			}
			for rows.Next() {
				var item logicalIndex
				if err := rows.Scan(&item.Bucket, &item.Name, &item.DataType, &item.Dimension,
					&item.DistanceMetric, &item.NonFilterable); err != nil {
					rows.Close()
					return err
				}
				indexes = append(indexes, item)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return err
			}
			rows.Close()
			if len(indexes) > 10000 {
				return fmt.Errorf("%w: too many logical pgvector indexes to safely adopt a physical database", ErrBackendUnavailable)
			}
		}

		var current pgVectorPhysicalDatabaseReference
		if err := s.withPGVectorPhysicalDatabaseTx(ctx, metadataTx, func(physicalTx pgx.Tx) error {
			var err error
			current, err = pgVectorPhysicalDatabaseReferenceTx(ctx, physicalTx)
			if err != nil {
				return err
			}
			if strings.TrimSpace(expectedPhysicalDatabase.ID) != "" &&
				!samePGVectorPhysicalDatabase(expectedPhysicalDatabase, current) {
				return fmt.Errorf("%w: pgvector physical database routing changed during readiness", ErrBackendUnavailable)
			}
			if found {
				if !samePGVectorPhysicalDatabase(binding.pgVectorPhysicalDatabaseReference, current) {
					return fmt.Errorf("%w: configured pgvector physical database differs from the persisted tenant binding", ErrBackendUnavailable)
				}
				return nil
			}
			for _, item := range indexes {
				if err := lockExternalPGVectorPhysicalTx(ctx, physicalTx, item.Bucket, item.Name); err != nil {
					return err
				}
				state, detail, err := s.inspectPGVectorPhysicalIndexTx(ctx, physicalTx, item.Index)
				if err != nil {
					return err
				}
				switch state {
				case pgVectorPhysicalCompatible:
				case pgVectorPhysicalAbsent:
					return fmt.Errorf("%w: cannot adopt pgvector database because physical index %q/%q is missing", ErrBackendUnavailable, item.Bucket, item.Name)
				default:
					return fmt.Errorf("%w: cannot adopt pgvector database because physical index %q/%q is incompatible: %s", ErrBackendUnavailable, item.Bucket, item.Name, detail)
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if found {
			return nil
		}

		if _, err := metadataTx.Exec(ctx, `
insert into storage.vector_physical_database_bindings(
  tenant_id,physical_database_id,physical_database_name
) values($1,$2,$3)
on conflict(tenant_id) do nothing`, s.tenantID, current.ID, current.Name); err != nil {
			return err
		}
		persisted, persistedFound, err := loadPGVectorPhysicalDatabaseBindingTx(ctx, metadataTx, s.tenantID)
		if err != nil {
			return err
		}
		if !persistedFound || !samePGVectorPhysicalDatabase(persisted.pgVectorPhysicalDatabaseReference, current) {
			return fmt.Errorf("%w: pgvector physical database binding changed during initialization", ErrBackendUnavailable)
		}
		return nil
	})
}

func (s *Service) validateIndex(index Index) error {
	maximum := maxVectorDimensions
	if s.backend == BackendPGVector {
		maximum = maxPGVectorDimensions
	}
	if index.Bucket == "" || len(index.Bucket) > 63 || !ValidIndexName(index.Name) ||
		index.Dimension < 1 || index.Dimension > maximum || index.DataType != "float32" ||
		(index.DistanceMetric != "cosine" && index.DistanceMetric != "euclidean") {
		return ErrInvalid
	}
	if index.NonFilterable == nil {
		return nil
	}
	if len(index.NonFilterable) < 1 || len(index.NonFilterable) > 10 {
		return ErrInvalid
	}
	seen := make(map[string]struct{}, len(index.NonFilterable))
	for _, key := range index.NonFilterable {
		if len(key) < 1 || len(key) > 63 {
			return ErrInvalid
		}
		if _, exists := seen[key]; exists {
			return ErrInvalid
		}
		seen[key] = struct{}{}
	}
	return nil
}

func ValidIndexName(name string) bool {
	return len(name) >= 3 && len(name) <= 45 && indexNamePattern.MatchString(name)
}

func ValidBucketName(name string) bool { return name != "" && len(name) <= 63 }

// legacyPGVectorTableName is the physical identifier used by early Go rewrite
// builds. Native Storage never hashes the logical names directly: it first
// maps them through the pgvector bucket shard and tenant-qualified index.
// Keep this helper only for fail-closed upgrade detection.
func legacyPGVectorTableName(bucket, index string) string {
	digest := sha256.Sum256([]byte(bucket + "\x00" + index))
	return "vector_" + hex.EncodeToString(digest[:12])
}

func pgVectorTableName(tenantID, bucket, index string) string {
	physicalBucket := "pgvector__" + bucket
	physicalIndex := tenantID + "-" + index
	digest := sha256.Sum256([]byte(physicalBucket + "\x00" + physicalIndex))
	return "vector_" + hex.EncodeToString(digest[:12])
}

func (s *Service) pgVectorTableName(bucket, index string) string {
	return pgVectorTableName(s.tenantID, bucket, index)
}

func (s *Service) pgVectorTableIdentifier(bucket, index string) string {
	return pgx.Identifier{"storage_vectors", s.pgVectorTableName(bucket, index)}.Sanitize()
}

func (s *Service) rejectLegacyPGVectorPhysicalIndexes(ctx context.Context) error {
	type logicalIndex struct{ bucket, name string }
	indexes := []logicalIndex{}
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	if err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		expectedPhysicalDatabase, err = s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `select bucket_id,name from storage.vector_indexes order by bucket_id,name`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item logicalIndex
			if err := rows.Scan(&item.bucket, &item.name); err != nil {
				return err
			}
			indexes = append(indexes, item)
		}
		return rows.Err()
	}); err != nil {
		return fmt.Errorf("%w: inspect pgvector logical metadata for legacy physical names: %w", ErrBackendUnavailable, err)
	}
	for _, item := range indexes {
		legacy := legacyPGVectorTableName(item.bucket, item.name)
		if legacy == s.pgVectorTableName(item.bucket, item.name) {
			continue
		}
		var exists bool
		if err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
			if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
				return err
			}
			return tx.QueryRow(ctx, `select to_regclass($1) is not null`, "storage_vectors."+legacy).Scan(&exists)
		}); err != nil {
			return fmt.Errorf("%w: inspect legacy pgvector physical index: %w", ErrBackendUnavailable, err)
		}
		if exists {
			return fmt.Errorf("%w: legacy Go pgvector table %q backs vector index %q/%q; migrate it to the native physical identifier before startup", ErrBackendUnavailable, legacy, item.bucket, item.name)
		}
	}
	return nil
}

func (s *Service) rejectLegacyPGVectorPhysicalIndexTx(ctx context.Context, tx pgx.Tx, index Index) error {
	legacy := legacyPGVectorTableName(index.Bucket, index.Name)
	if legacy == s.pgVectorTableName(index.Bucket, index.Name) {
		return nil
	}
	var exists bool
	if err := tx.QueryRow(ctx, `select to_regclass($1) is not null`, "storage_vectors."+legacy).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return fmt.Errorf("%w: legacy Go pgvector table %q exists for vector index %q/%q; explicit native-name migration is required", ErrBackendUnavailable, legacy, index.Bucket, index.Name)
	}
	return nil
}

func (s *Service) createPGVectorIndexTx(ctx context.Context, tx pgx.Tx, index Index) error {
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-shards',0))`); err != nil {
		return err
	}
	shardKey := "pgvector__" + index.Bucket
	if _, err := tx.Exec(ctx, `insert into public.shard(kind,shard_key,capacity,status,next_slot)
		values($1,$2,10000,'active',0) on conflict(kind,shard_key) do nothing`, vectorResourceKind, shardKey); err != nil {
		return err
	}
	var shardID int64
	if err := tx.QueryRow(ctx, `select id from public.shard where kind=$1 and shard_key=$2 and status='active' for update`, vectorResourceKind, shardKey).Scan(&shardID); err != nil {
		return fmt.Errorf("select vector shard: %w", err)
	}
	resourceID := vectorResourceID(index.Bucket, index.Name)
	// A free slot may still carry a cancelled, expired, or timed-out pending
	// reservation for another resource. Reclaim every stale reservation on the
	// locked shard before choosing a slot, otherwise the slot-level unique key
	// can reject an otherwise valid new reservation.
	if _, err := tx.Exec(ctx, `with reclaimed as (
		delete from public.shard_reservation
		where shard_id=$1
		  and (status in ('cancelled','expired') or (status='pending' and lease_expires_at<=now()))
		returning shard_id,slot_no
	)
	update public.shard_slots sl set tenant_id=null,resource_id=null
	from reclaimed r
	where sl.shard_id=r.shard_id and sl.slot_no=r.slot_no and sl.resource_id is null`, shardID); err != nil {
		return err
	}

	var slotNo int
	err := tx.QueryRow(ctx, `with pick as (
		select sl.slot_no from public.shard_slots sl
		where sl.shard_id=$1 and sl.resource_id is null
		  and not exists (select 1 from public.shard_reservation r where r.shard_id=sl.shard_id and r.slot_no=sl.slot_no and (r.status='confirmed' or (r.status='pending' and r.lease_expires_at>now())))
		order by sl.slot_no limit 1 for update skip locked
	)
	update public.shard_slots sl set tenant_id=$2
	from pick where sl.shard_id=$1 and sl.slot_no=pick.slot_no returning sl.slot_no`, shardID, s.tenantID).Scan(&slotNo)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `update public.shard set next_slot=next_slot+1 where id=$1 and next_slot<capacity returning next_slot-1`, shardID).Scan(&slotNo)
		if errors.Is(err, pgx.ErrNoRows) {
			return errors.New("no active vector shard has remaining capacity")
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `insert into public.shard_slots(shard_id,slot_no,tenant_id) values($1,$2,$3)`, shardID, slotNo, s.tenantID); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}

	reservationID := uuid.NewString()
	if _, err := tx.Exec(ctx, `insert into public.shard_reservation(id,kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
		values($1,$2,$3,$4,$5,$6,'pending',now()+($7::bigint*interval '1 millisecond'))`, reservationID, vectorResourceKind, s.tenantID, resourceID, shardID, slotNo, vectorLease.Milliseconds()); err != nil {
		return fmt.Errorf("reserve vector shard: %w", err)
	}

	if err := s.createPGVectorPhysicalIndexTx(ctx, tx, index); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `update public.shard_slots set tenant_id=$3,resource_id=$4 where shard_id=$1 and slot_no=$2`, shardID, slotNo, s.tenantID, resourceID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `update public.shard_reservation set status='confirmed' where id=$1 and status='pending'`, reservationID); err != nil {
		return err
	}
	return nil
}

func (s *Service) createPGVectorPhysicalIndexTx(ctx context.Context, tx pgx.Tx, index Index) error {
	table := s.pgVectorTableIdentifier(index.Bucket, index.Name)
	createTable := fmt.Sprintf(`create table %s (key text primary key, embedding public.halfvec(%d) not null, metadata jsonb not null default '{}'::jsonb)`, table, index.Dimension)
	if _, err := tx.Exec(ctx, createTable); err != nil {
		return fmt.Errorf("create physical vector index: %w", err)
	}
	opclass := "public.halfvec_cosine_ops"
	if index.DistanceMetric == "euclidean" {
		opclass = "public.halfvec_l2_ops"
	}
	indexIdentifier := pgx.Identifier{s.pgVectorTableName(index.Bucket, index.Name) + "_hnsw"}.Sanitize()
	if _, err := tx.Exec(ctx, fmt.Sprintf(`create index %s on %s using hnsw (embedding %s)`, indexIdentifier, table, opclass)); err != nil {
		return fmt.Errorf("create HNSW index: %w", err)
	}
	return nil
}

func (s *Service) usesExternalPGVectorDatabase() bool {
	return s.backend == BackendPGVector && s.vectorDB != nil && s.vectorDB != s.db
}

type pgVectorPhysicalState uint8

const (
	pgVectorPhysicalAbsent pgVectorPhysicalState = iota
	pgVectorPhysicalCompatible
	pgVectorPhysicalIncompatible
)

const pgVectorDeleteAfterPhysicalDrop = "after-physical-drop"

const pgVectorDeletionReconcileBatchSize = 32

// pgvector defaults hnsw.ef_search to 40. That budget is sufficient for
// small indexes, but is below the recall target on the supported 5k x 128
// ANN workload. Keep a higher floor so recall does not depend on the random
// HNSW graph built for a particular index; topK remains the lower bound for
// larger requests.
const defaultPGVectorHNSWEfSearch = 100

func pgVectorHNSWEfSearch(topK int) int {
	return max(topK, defaultPGVectorHNSWEfSearch)
}

type pgVectorDeletionIntent struct {
	TenantID             string
	Bucket               string
	Index                string
	IndexID              string
	PhysicalTable        string
	PhysicalDatabaseID   string
	PhysicalDatabaseName string
	PhysicalRelationOID  int64
}

type pgVectorDeletionRecord struct {
	intent   pgVectorDeletionIntent
	pending  bool
	complete bool
}

// createExternalPGVectorIndex keeps the metadata transaction (and its
// cross-process advisory lock) open across the physical-database transaction.
// That is the serialization boundary for Create, interrupted-create recovery,
// and Delete. It prevents a provider conflict from deleting metadata owned by
// another request and closes the drop/recreate/delete interleaving window.
func (s *Service) createExternalPGVectorIndex(ctx context.Context, requested Index) error {
	var createdAt time.Time
	var createdPhysical bool
	var operationErr error
	transactionBodySucceeded := false

	err := s.runPGVectorMetadataTx(ctx, func(tx pgx.Tx) error {
		if err := lockExternalPGVectorMetadataTx(ctx, tx, s.tenantID, requested.Bucket, requested.Name); err != nil {
			return err
		}
		expectedPhysicalDatabase, err := s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		if err != nil {
			return err
		}
		// Retain the early check for a cheap fail-closed path, but never rely on
		// it for authority: every later physical checkout repeats this comparison
		// in the same transaction that inspects or mutates the relation.
		if err := s.withPGVectorPhysicalDatabaseTx(ctx, tx, func(physicalTx pgx.Tx) error {
			return verifyPGVectorPhysicalDatabaseReferenceTx(ctx, physicalTx, expectedPhysicalDatabase)
		}); err != nil {
			return err
		}
		_, deletionPending, err := s.loadPGVectorDeletionIntentTx(ctx, tx, requested.Bucket, requested.Name)
		if err != nil {
			return err
		}
		if deletionPending {
			return errPGVectorDeletePending
		}

		stored := Index{Bucket: requested.Bucket}
		err = tx.QueryRow(ctx, `
select name,data_type,dimension,distance_metric,
       coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb),created_at
from storage.vector_indexes where bucket_id=$1 and name=$2`, requested.Bucket, requested.Name).Scan(
			&stored.Name, &stored.DataType, &stored.Dimension, &stored.DistanceMetric,
			&stored.NonFilterable, &stored.CreatedAt,
		)
		if err == nil {
			if !sameS3IndexDefinition(stored, requested) {
				return &ConflictError{Resource: "vector index", Name: requested.Name}
			}
			createdAt = stored.CreatedAt
			state, created, ensureErr := s.ensureExternalPGVectorPhysicalIndex(ctx, expectedPhysicalDatabase, stored)
			createdPhysical = createdPhysical || created
			if ensureErr != nil {
				return ensureErr
			}
			switch state {
			case pgVectorPhysicalCompatible:
				if !created {
					return &ConflictError{Resource: "vector index", Name: requested.Name}
				}
				// A prior process committed logical metadata and crashed before
				// creating the physical relation. Same-definition Create adopts
				// the generation after repairing it.
				transactionBodySucceeded = true
				return nil
			case pgVectorPhysicalIncompatible:
				operationErr = incompatiblePGVectorPhysicalError(requested, nil)
				// Retain the logical generation as a durable diagnostic/recovery
				// fence. Never remove metadata merely because a relation name was
				// occupied by an incompatible object.
				transactionBodySucceeded = true
				return nil
			default:
				return fmt.Errorf("%w: physical pgvector index %q was not created", ErrProviderFailure, requested.Name)
			}
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}

		var bucketExists bool
		if err := tx.QueryRow(ctx, `select exists(select 1 from storage.buckets_vectors where id=$1)`, requested.Bucket).Scan(&bucketExists); err != nil {
			return err
		}
		if !bucketExists {
			return &NotFoundError{Name: requested.Bucket}
		}
		var count int
		if err := tx.QueryRow(ctx, `select count(*) from storage.vector_indexes where bucket_id=$1`, requested.Bucket).Scan(&count); err != nil {
			return err
		}
		if count >= s.maxIndexes {
			return &QuotaError{Resource: "indexes", Limit: s.maxIndexes}
		}
		if err := tx.QueryRow(ctx, `
insert into storage.vector_indexes(bucket_id,name,data_type,dimension,distance_metric,metadata_configuration)
values($1,$2,$3,$4,$5,$6) returning created_at`,
			requested.Bucket, requested.Name, requested.DataType, requested.Dimension,
			requested.DistanceMetric, vectorMetadataConfiguration(requested.NonFilterable),
		).Scan(&createdAt); err != nil {
			return normalize(err)
		}

		state, created, ensureErr := s.ensureExternalPGVectorPhysicalIndex(ctx, expectedPhysicalDatabase, requested)
		createdPhysical = createdPhysical || created
		if ensureErr != nil {
			return ensureErr
		}
		if state == pgVectorPhysicalIncompatible {
			operationErr = incompatiblePGVectorPhysicalError(requested, nil)
			// Commit the exact logical generation so retries remain fenced and
			// operators can diagnose the incompatible physical relation.
			transactionBodySucceeded = true
			return nil
		}
		if state != pgVectorPhysicalCompatible {
			return fmt.Errorf("%w: physical pgvector index %q was not created", ErrProviderFailure, requested.Name)
		}
		transactionBodySucceeded = true
		return nil
	})
	if err == nil {
		return operationErr
	}
	if !transactionBodySucceeded {
		return err
	}

	// Commit acknowledgements are ambiguous: the server may have committed the
	// metadata transaction before the connection returned an error. Re-lock and
	// generation-check before either accepting the operation or compensating.
	landed, resolutionErr := s.resolveExternalPGVectorCreateCommit(ctx, requested, createdAt, createdPhysical, operationErr)
	if landed {
		return operationErr
	}
	if resolutionErr != nil {
		return errors.Join(err, resolutionErr)
	}
	return err
}

// deletePGVectorIndex is a durable two-database saga. The intent transaction
// commits before any physical DROP. If the process exits after the DROP, the
// intent and generation-fenced logical row remain and Ready/Get/Create/Delete
// can safely resume the operation. The same path also works when both roles
// share one database; physical cleanup then runs in the metadata transaction
// and never nests a second pool checkout.
func (s *Service) deletePGVectorIndex(ctx context.Context, bucket, index string) error {
	record, err := s.recordPGVectorDeletionIntent(ctx, bucket, index)
	if err != nil {
		return err
	}
	if record.complete {
		return nil
	}
	_, err = s.reconcilePGVectorDeletion(ctx, bucket, index)
	return err
}

func (s *Service) recordPGVectorDeletionIntent(ctx context.Context, bucket, index string) (pgVectorDeletionRecord, error) {
	record, bodySucceeded, err := s.recordPGVectorDeletionIntentWith(ctx, s.runPGVectorMetadataTx, bucket, index, "")
	if err == nil || !bodySucceeded {
		return record, err
	}

	// A COMMIT acknowledgement can be lost after the intent is durable. Resolve
	// on a fresh connection and fence against deleting a newer logical ID.
	resolveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	resolved, _, resolveErr := s.recordPGVectorDeletionIntentWith(resolveCtx, s.db.Super, bucket, index, record.intent.IndexID)
	if resolveErr != nil {
		return record, errors.Join(err, fmt.Errorf("recheck pgvector deletion intent commit: %w", resolveErr))
	}
	return resolved, nil
}

type pgVectorMetadataRunner func(context.Context, func(pgx.Tx) error) error

func (s *Service) recordPGVectorDeletionIntentWith(
	ctx context.Context,
	run pgVectorMetadataRunner,
	bucket, index, expectedIndexID string,
) (pgVectorDeletionRecord, bool, error) {
	var record pgVectorDeletionRecord
	bodySucceeded := false
	err := run(ctx, func(tx pgx.Tx) error {
		if err := lockExternalPGVectorMetadataTx(ctx, tx, s.tenantID, bucket, index); err != nil {
			return err
		}
		expectedPhysicalDatabase, err := s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := s.withPGVectorPhysicalDatabaseTx(ctx, tx, func(physicalTx pgx.Tx) error {
			return verifyPGVectorPhysicalDatabaseReferenceTx(ctx, physicalTx, expectedPhysicalDatabase)
		}); err != nil {
			return err
		}
		intent, found, err := s.loadPGVectorDeletionIntentTx(ctx, tx, bucket, index)
		if err != nil {
			return err
		}
		currentID, currentFound, err := currentPGVectorIndexIDTx(ctx, tx, bucket, index)
		if err != nil {
			return err
		}
		if found {
			intentPhysicalDatabase := pgVectorPhysicalDatabaseReference{
				ID: intent.PhysicalDatabaseID, Name: intent.PhysicalDatabaseName,
			}
			if !samePGVectorPhysicalDatabase(expectedPhysicalDatabase, intentPhysicalDatabase) {
				return fmt.Errorf("%w: pgvector deletion intent differs from the persisted tenant binding", ErrBackendUnavailable)
			}
			if expectedIndexID != "" && intent.IndexID != expectedIndexID {
				record.complete = true
				bodySucceeded = true
				return nil
			}
			if currentFound && currentID != intent.IndexID {
				return fmt.Errorf("%w: pgvector deletion intent generation differs from current logical index", ErrProviderFailure)
			}
			if intent.PhysicalTable != s.pgVectorTableName(bucket, index) {
				return fmt.Errorf("%w: pgvector deletion intent physical identifier is incompatible", ErrProviderFailure)
			}
			record.intent = intent
			record.pending = true
			bodySucceeded = true
			return nil
		}
		if !currentFound {
			if expectedIndexID != "" {
				record.complete = true
				bodySucceeded = true
				return nil
			}
			return &NotFoundError{Name: index}
		}
		if expectedIndexID != "" && currentID != expectedIndexID {
			record.complete = true
			bodySucceeded = true
			return nil
		}

		physicalDatabaseID, physicalDatabaseName, physicalOID, err := s.capturePGVectorPhysicalGeneration(
			ctx, tx, expectedPhysicalDatabase, bucket, index,
		)
		if err != nil {
			return err
		}
		intent = pgVectorDeletionIntent{
			TenantID:             s.tenantID,
			Bucket:               bucket,
			Index:                index,
			IndexID:              currentID,
			PhysicalTable:        s.pgVectorTableName(bucket, index),
			PhysicalDatabaseID:   physicalDatabaseID,
			PhysicalDatabaseName: physicalDatabaseName,
			PhysicalRelationOID:  physicalOID,
		}
		_, err = tx.Exec(ctx, `
insert into storage.vector_index_deletions(
  tenant_id,bucket_id,index_name,index_id,physical_table_name,
  physical_database_id,physical_database_name,physical_relation_oid
) values($1,$2,$3,$4,$5,$6,$7,nullif($8,0))`,
			intent.TenantID, intent.Bucket, intent.Index, intent.IndexID,
			intent.PhysicalTable, intent.PhysicalDatabaseID, intent.PhysicalDatabaseName,
			intent.PhysicalRelationOID)
		if err != nil {
			return err
		}
		record.intent = intent
		record.pending = true
		bodySucceeded = true
		return nil
	})
	return record, bodySucceeded, err
}

func (s *Service) reconcilePGVectorDeletions(ctx context.Context, bucket string) error {
	type resource struct{ bucket, index string }
	var highWater resource
	highWaterFound := false
	if err := s.db.Super(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
select bucket_id,index_name
from storage.vector_index_deletions
where tenant_id=$1 and ($2='' or bucket_id=$2)
order by bucket_id desc,index_name desc
limit 1`, s.tenantID, bucket).Scan(&highWater.bucket, &highWater.index)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		highWaterFound = err == nil
		return err
	}); err != nil {
		return err
	}
	if !highWaterFound {
		return nil
	}

	// Bound one readiness/request pass to the backlog visible at entry. Keyset
	// batches avoid both unbounded memory and the former >10,000 hard failure;
	// intents inserted concurrently at or before the cursor are safely picked
	// up by the next readiness or request reconciliation.
	cursor := resource{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		resources := make([]resource, 0, pgVectorDeletionReconcileBatchSize)
		if err := s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
select bucket_id,index_name
from storage.vector_index_deletions
where tenant_id=$1 and ($2='' or bucket_id=$2)
  and (bucket_id>$3 or (bucket_id=$3 and index_name>$4))
  and (bucket_id<$5 or (bucket_id=$5 and index_name<=$6))
order by bucket_id,index_name
limit $7`, s.tenantID, bucket, cursor.bucket, cursor.index,
				highWater.bucket, highWater.index, pgVectorDeletionReconcileBatchSize)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var item resource
				if err := rows.Scan(&item.bucket, &item.index); err != nil {
					return err
				}
				resources = append(resources, item)
			}
			return rows.Err()
		}); err != nil {
			return err
		}
		if len(resources) == 0 {
			return nil
		}
		for _, item := range resources {
			if _, err := s.reconcilePGVectorDeletion(ctx, item.bucket, item.index); err != nil {
				return err
			}
			cursor = item
		}
	}
}

func (s *Service) reconcilePGVectorDeletionIfPending(ctx context.Context, bucket, index string) (bool, error) {
	pending := false
	if err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists(
  select 1 from storage.vector_index_deletions
  where tenant_id=$1 and bucket_id=$2 and index_name=$3
)`, s.tenantID, bucket, index).Scan(&pending)
	}); err != nil {
		return false, err
	}
	if !pending {
		return false, nil
	}
	return s.reconcilePGVectorDeletion(ctx, bucket, index)
}

func (s *Service) reconcilePGVectorDeletion(ctx context.Context, bucket, index string) (bool, error) {
	var intent pgVectorDeletionIntent
	found := false
	bodySucceeded := false
	err := s.runPGVectorMetadataTx(ctx, func(tx pgx.Tx) error {
		if err := lockExternalPGVectorMetadataTx(ctx, tx, s.tenantID, bucket, index); err != nil {
			return err
		}
		expectedPhysicalDatabase, err := s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		if err != nil {
			return err
		}
		if err := s.withPGVectorPhysicalDatabaseTx(ctx, tx, func(physicalTx pgx.Tx) error {
			return verifyPGVectorPhysicalDatabaseReferenceTx(ctx, physicalTx, expectedPhysicalDatabase)
		}); err != nil {
			return err
		}
		intent, found, err = s.loadPGVectorDeletionIntentTx(ctx, tx, bucket, index)
		if err != nil || !found {
			bodySucceeded = err == nil
			return err
		}
		if intent.PhysicalTable != s.pgVectorTableName(bucket, index) {
			return fmt.Errorf("%w: pgvector deletion intent physical identifier is incompatible", ErrProviderFailure)
		}
		intentPhysicalDatabase := pgVectorPhysicalDatabaseReference{
			ID: intent.PhysicalDatabaseID, Name: intent.PhysicalDatabaseName,
		}
		if !samePGVectorPhysicalDatabase(expectedPhysicalDatabase, intentPhysicalDatabase) {
			return fmt.Errorf("%w: pgvector deletion intent differs from the persisted tenant binding", ErrBackendUnavailable)
		}
		currentID, currentFound, err := currentPGVectorIndexIDTx(ctx, tx, bucket, index)
		if err != nil {
			return err
		}
		if currentFound && currentID != intent.IndexID {
			return fmt.Errorf("%w: refusing to delete a newer pgvector index generation", ErrProviderFailure)
		}
		if err := s.dropPGVectorPhysicalDeletion(ctx, tx, expectedPhysicalDatabase, intent); err != nil {
			return err
		}
		if s.pgVectorDeleteCheckpoint != nil {
			if err := s.pgVectorDeleteCheckpoint(pgVectorDeleteAfterPhysicalDrop); err != nil {
				return err
			}
		}
		if err := s.releasePGVectorReservationTx(ctx, tx, bucket, index); err != nil {
			return err
		}
		if currentFound {
			tag, err := tx.Exec(ctx, `
delete from storage.vector_indexes where bucket_id=$1 and name=$2 and id=$3`, bucket, index, intent.IndexID)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errors.New("logical vector index generation changed during delete")
			}
		}
		tag, err := tx.Exec(ctx, `
delete from storage.vector_index_deletions
where tenant_id=$1 and bucket_id=$2 and index_name=$3 and index_id=$4`,
			intent.TenantID, intent.Bucket, intent.Index, intent.IndexID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("pgvector deletion intent generation changed")
		}
		bodySucceeded = true
		return nil
	})
	if err == nil || !found || !bodySucceeded {
		return found, err
	}

	landed, checkErr := s.pgVectorDeletionCommitLanded(ctx, intent)
	if checkErr != nil {
		return true, errors.Join(err, fmt.Errorf("recheck ambiguous pgvector deletion commit: %w", checkErr))
	}
	if landed {
		return true, nil
	}
	return true, err
}

func (s *Service) loadPGVectorDeletionIntentTx(ctx context.Context, tx pgx.Tx, bucket, index string) (pgVectorDeletionIntent, bool, error) {
	intent := pgVectorDeletionIntent{}
	err := tx.QueryRow(ctx, `
select tenant_id,bucket_id,index_name,index_id,physical_table_name,
       physical_database_id::text,physical_database_name,
       coalesce(physical_relation_oid,0)
from storage.vector_index_deletions
where tenant_id=$1 and bucket_id=$2 and index_name=$3`, s.tenantID, bucket, index).Scan(
		&intent.TenantID, &intent.Bucket, &intent.Index, &intent.IndexID,
		&intent.PhysicalTable, &intent.PhysicalDatabaseID, &intent.PhysicalDatabaseName,
		&intent.PhysicalRelationOID,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgVectorDeletionIntent{}, false, nil
	}
	return intent, err == nil, err
}

func currentPGVectorIndexIDTx(ctx context.Context, tx pgx.Tx, bucket, index string) (string, bool, error) {
	var id string
	err := tx.QueryRow(ctx, `
select id from storage.vector_indexes where bucket_id=$1 and name=$2`, bucket, index).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	return id, err == nil, err
}

func (s *Service) runPGVectorMetadataTx(ctx context.Context, fn func(pgx.Tx) error) error {
	if s.metadataTx != nil {
		return s.metadataTx(ctx, fn)
	}
	return s.db.Super(ctx, fn)
}

func (s *Service) runPGVectorPhysicalTx(ctx context.Context, fn func(pgx.Tx) error) error {
	if s.vectorTx != nil {
		return s.vectorTx(ctx, fn)
	}
	return s.vectorDB.Super(ctx, fn)
}

func (s *Service) runBoundPGVectorPhysicalTx(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	fn func(pgx.Tx) error,
) error {
	return s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		// This must be the first database-dependent action in the transaction.
		// A pooler or routing proxy may send consecutive checkouts to different
		// databases, so an earlier successful checkout cannot authorize this one.
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		return fn(tx)
	})
}

func (s *Service) pgVectorIndexAndPhysicalDatabaseBinding(
	ctx context.Context,
	bucket, index string,
) (Index, pgVectorPhysicalDatabaseReference, error) {
	if _, err := s.reconcilePGVectorDeletionIfPending(ctx, bucket, index); err != nil {
		return Index{}, pgVectorPhysicalDatabaseReference{}, err
	}
	result := Index{Bucket: bucket}
	var expected pgVectorPhysicalDatabaseReference
	err := s.runPGVectorMetadataTx(ctx, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `
select name,data_type,dimension,distance_metric,
       coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb),created_at
from storage.vector_indexes where bucket_id=$1 and name=$2`, bucket, index).Scan(
			&result.Name, &result.DataType, &result.Dimension, &result.DistanceMetric,
			&result.NonFilterable, &result.CreatedAt,
		); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return &NotFoundError{Name: index}
			}
			return err
		}
		var err error
		expected, err = s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		return err
	})
	return result, expected, err
}

func lockExternalPGVectorMetadataTx(ctx context.Context, tx pgx.Tx, tenantID, bucket, index string) error {
	// The bucket lock preserves quota and DeleteBucket serialization; the
	// resource lock documents and enforces the narrower Create/Recover/Delete
	// state-machine identity. Every path takes them in this fixed order.
	if err := lockPGVectorPhysicalDatabaseBindingTx(ctx, tx, tenantID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+bucket); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index:"+vectorResourceID(bucket, index))
	return err
}

func lockExternalPGVectorPhysicalTx(ctx context.Context, tx pgx.Tx, bucket, index string) error {
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:pgvector-physical:"+vectorResourceID(bucket, index))
	return err
}

func (s *Service) ensureExternalPGVectorPhysicalIndex(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	index Index,
) (pgVectorPhysicalState, bool, error) {
	state := pgVectorPhysicalAbsent
	detail := ""
	attemptedCreate := false
	err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, tx, index.Bucket, index.Name); err != nil {
			return err
		}
		if err := s.rejectLegacyPGVectorPhysicalIndexTx(ctx, tx, index); err != nil {
			return err
		}
		var inspectErr error
		state, detail, inspectErr = s.inspectPGVectorPhysicalIndexTx(ctx, tx, index)
		if inspectErr != nil || state != pgVectorPhysicalAbsent {
			return inspectErr
		}
		attemptedCreate = true
		return s.createPGVectorPhysicalIndexTx(ctx, tx, index)
	})
	if err == nil {
		if attemptedCreate {
			return pgVectorPhysicalCompatible, true, nil
		}
		return state, false, nil
	}

	providerErr := normalizePGVectorError(err, index.Name)
	if !attemptedCreate {
		return pgVectorPhysicalAbsent, false, providerErr
	}
	// A COMMIT acknowledgement may be lost after PostgreSQL durably creates the
	// table and HNSW index. Inspect from a fresh transaction before cleanup.
	recheckCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	state, detail, inspectErr := s.inspectExternalPGVectorPhysicalIndexAgainst(recheckCtx, expectedPhysicalDatabase, index)
	if inspectErr != nil {
		return pgVectorPhysicalAbsent, false, errors.Join(providerErr, fmt.Errorf("recheck ambiguous pgvector create: %w", inspectErr))
	}
	if state == pgVectorPhysicalCompatible {
		return state, true, nil
	}
	if state == pgVectorPhysicalIncompatible {
		return state, false, incompatiblePGVectorPhysicalError(index, errors.Join(providerErr, errors.New(detail)))
	}
	return state, false, providerErr
}

func (s *Service) inspectExternalPGVectorPhysicalIndex(ctx context.Context, index Index) (pgVectorPhysicalState, string, error) {
	var expected pgVectorPhysicalDatabaseReference
	if err := s.runPGVectorMetadataTx(ctx, func(tx pgx.Tx) error {
		var err error
		expected, err = s.requiredPGVectorPhysicalDatabaseBindingTx(ctx, tx)
		return err
	}); err != nil {
		return pgVectorPhysicalAbsent, "", err
	}
	return s.inspectExternalPGVectorPhysicalIndexAgainst(ctx, expected, index)
}

func (s *Service) inspectExternalPGVectorPhysicalIndexAgainst(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	index Index,
) (pgVectorPhysicalState, string, error) {
	state := pgVectorPhysicalAbsent
	detail := ""
	err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, tx, index.Bucket, index.Name); err != nil {
			return err
		}
		var inspectErr error
		state, detail, inspectErr = s.inspectPGVectorPhysicalIndexTx(ctx, tx, index)
		return inspectErr
	})
	return state, detail, err
}

func (s *Service) inspectPGVectorPhysicalIndexTx(ctx context.Context, tx pgx.Tx, index Index) (pgVectorPhysicalState, string, error) {
	var relationOID int64
	var relationKind string
	var ownedByDatabase, privateACL bool
	err := tx.QueryRow(ctx, `
select c.oid::bigint,c.relkind::text,c.relowner=d.datdba,
       not exists (
         select 1 from aclexplode(coalesce(c.relacl,acldefault('r',c.relowner))) acl
         where acl.grantee<>c.relowner
       )
from pg_class c
join pg_namespace n on n.oid=c.relnamespace
cross join pg_database d
where n.nspname='storage_vectors' and c.relname=$1 and d.datname=current_database()`,
		s.pgVectorTableName(index.Bucket, index.Name),
	).Scan(&relationOID, &relationKind, &ownedByDatabase, &privateACL)
	if errors.Is(err, pgx.ErrNoRows) {
		return pgVectorPhysicalAbsent, "", nil
	}
	if err != nil {
		return pgVectorPhysicalAbsent, "", err
	}

	type columnShape struct {
		dataType string
		notNull  bool
		default_ string
	}
	columns := map[string]columnShape{}
	rows, err := tx.Query(ctx, `
select a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
       coalesce(pg_get_expr(def.adbin,def.adrelid),'')
from pg_attribute a
left join pg_attrdef def on def.adrelid=a.attrelid and def.adnum=a.attnum
where a.attrelid=$1::oid and a.attnum>0 and not a.attisdropped
order by a.attnum`, relationOID)
	if err != nil {
		return pgVectorPhysicalAbsent, "", err
	}
	for rows.Next() {
		var name string
		var shape columnShape
		if err := rows.Scan(&name, &shape.dataType, &shape.notNull, &shape.default_); err != nil {
			rows.Close()
			return pgVectorPhysicalAbsent, "", err
		}
		columns[name] = shape
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return pgVectorPhysicalAbsent, "", err
	}
	rows.Close()

	var primaryKey, hnswIndex bool
	expectedOpclass := "halfvec_cosine_ops"
	if index.DistanceMetric == "euclidean" {
		expectedOpclass = "halfvec_l2_ops"
	}
	expectedIndexName := s.pgVectorTableName(index.Bucket, index.Name) + "_hnsw"
	if err := tx.QueryRow(ctx, `
select
  exists (
    select 1 from pg_constraint con
    join pg_attribute keycol on keycol.attrelid=con.conrelid and keycol.attname='key'
    where con.conrelid=$1::oid and con.contype='p'
      and cardinality(con.conkey)=1 and con.conkey[1]=keycol.attnum
  ),
  exists (
    select 1
    from pg_index pi
    join pg_class idx on idx.oid=pi.indexrelid
    join pg_namespace idxns on idxns.oid=idx.relnamespace
    join pg_am am on am.oid=idx.relam
    join pg_opclass opc on opc.oid=pi.indclass[0]
    join pg_namespace opcns on opcns.oid=opc.opcnamespace
    join pg_attribute embedding on embedding.attrelid=pi.indrelid and embedding.attname='embedding'
    where pi.indrelid=$1::oid and pi.indisvalid and pi.indisready
      and pi.indnkeyatts=1 and pi.indkey[0]=embedding.attnum
      and pi.indpred is null and pi.indexprs is null
      and idxns.nspname='storage_vectors' and idx.relname=$2
      and am.amname='hnsw' and opcns.nspname='public' and opc.opcname=$3
  )`, relationOID, expectedIndexName, expectedOpclass).Scan(&primaryKey, &hnswIndex); err != nil {
		return pgVectorPhysicalAbsent, "", err
	}

	expectedEmbeddingType := fmt.Sprintf("halfvec(%d)", index.Dimension)
	keyColumn, keyOK := columns["key"]
	embeddingColumn, embeddingOK := columns["embedding"]
	metadataColumn, metadataOK := columns["metadata"]
	embeddingType := strings.TrimPrefix(embeddingColumn.dataType, "public.")
	reasons := []string{}
	if relationKind != "r" {
		reasons = append(reasons, "relation is not a table")
	}
	if !ownedByDatabase || !privateACL {
		reasons = append(reasons, "table owner or ACL is unsafe")
	}
	if len(columns) != 3 || !keyOK || keyColumn.dataType != "text" || !keyColumn.notNull {
		reasons = append(reasons, "key column shape differs")
	}
	if !embeddingOK || embeddingType != expectedEmbeddingType || !embeddingColumn.notNull {
		reasons = append(reasons, "embedding dimension/type differs")
	}
	if !metadataOK || metadataColumn.dataType != "jsonb" || !metadataColumn.notNull || !strings.Contains(metadataColumn.default_, "'{}'::jsonb") {
		reasons = append(reasons, "metadata column shape/default differs")
	}
	if !primaryKey {
		reasons = append(reasons, "key primary key is missing")
	}
	if !hnswIndex {
		reasons = append(reasons, "expected HNSW opclass/index is missing")
	}
	if len(reasons) > 0 {
		return pgVectorPhysicalIncompatible, strings.Join(reasons, "; "), nil
	}
	return pgVectorPhysicalCompatible, "", nil
}

func incompatiblePGVectorPhysicalError(index Index, cause error) error {
	err := fmt.Errorf("%w: physical pgvector index %q exists with an incompatible shape; logical metadata was retained", ErrProviderFailure, index.Name)
	if cause != nil {
		return errors.Join(err, cause)
	}
	return err
}

func (s *Service) resolveExternalPGVectorCreateCommit(ctx context.Context, index Index, createdAt time.Time, createdPhysical bool, operationErr error) (bool, error) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	landed := false
	err := s.db.Super(cleanupCtx, func(tx pgx.Tx) error {
		if err := lockExternalPGVectorMetadataTx(cleanupCtx, tx, s.tenantID, index.Bucket, index.Name); err != nil {
			return err
		}
		expectedPhysicalDatabase, err := s.requiredPGVectorPhysicalDatabaseBindingTx(cleanupCtx, tx)
		if err != nil {
			return err
		}
		if err := s.withPGVectorPhysicalDatabaseTx(cleanupCtx, tx, func(physicalTx pgx.Tx) error {
			return verifyPGVectorPhysicalDatabaseReferenceTx(cleanupCtx, physicalTx, expectedPhysicalDatabase)
		}); err != nil {
			return err
		}
		var currentCreatedAt time.Time
		err = tx.QueryRow(cleanupCtx, `
select created_at from storage.vector_indexes where bucket_id=$1 and name=$2`, index.Bucket, index.Name).Scan(&currentCreatedAt)
		if err == nil {
			if !currentCreatedAt.Equal(createdAt) {
				return errors.New("logical pgvector index generation changed")
			}
			state, _, inspectErr := s.inspectExternalPGVectorPhysicalIndexAgainst(cleanupCtx, expectedPhysicalDatabase, index)
			if inspectErr != nil {
				return inspectErr
			}
			landed = state == pgVectorPhysicalCompatible || (operationErr != nil && state == pgVectorPhysicalIncompatible)
			if !landed {
				return errors.New("logical metadata committed without the expected physical pgvector shape")
			}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !createdPhysical {
			return nil
		}
		// This exact generation did not commit and this request created the
		// physical object. The metadata lock excludes adoption while cleanup
		// takes the matching physical lock and drops it.
		return s.dropExternalPGVectorPhysicalIndex(cleanupCtx, expectedPhysicalDatabase, index.Bucket, index.Name)
	})
	return landed, err
}

func (s *Service) capturePGVectorPhysicalGeneration(
	ctx context.Context,
	metadataTx pgx.Tx,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	bucket, index string,
) (string, string, int64, error) {
	if s.vectorDB == s.db {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, metadataTx, expectedPhysicalDatabase); err != nil {
			return "", "", 0, err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, metadataTx, bucket, index); err != nil {
			return "", "", 0, err
		}
		identity, err := pgVectorPhysicalDatabaseIdentityTx(ctx, metadataTx)
		if err != nil {
			return "", "", 0, err
		}
		databaseName, err := pgVectorPhysicalDatabaseNameTx(ctx, metadataTx)
		if err != nil {
			return "", "", 0, err
		}
		oid, err := s.pgVectorPhysicalRelationOIDTx(ctx, metadataTx, bucket, index)
		return identity, databaseName, oid, err
	}
	var identity string
	var databaseName string
	var oid int64
	err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, tx, bucket, index); err != nil {
			return err
		}
		var err error
		identity, err = pgVectorPhysicalDatabaseIdentityTx(ctx, tx)
		if err != nil {
			return err
		}
		databaseName, err = pgVectorPhysicalDatabaseNameTx(ctx, tx)
		if err != nil {
			return err
		}
		oid, err = s.pgVectorPhysicalRelationOIDTx(ctx, tx, bucket, index)
		return err
	})
	return identity, databaseName, oid, err
}

func (s *Service) pgVectorPhysicalRelationOIDTx(ctx context.Context, tx pgx.Tx, bucket, index string) (int64, error) {
	var oid int64
	err := tx.QueryRow(ctx, `
select c.oid::bigint
from pg_class c join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage_vectors' and c.relname=$1`, s.pgVectorTableName(bucket, index)).Scan(&oid)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return oid, err
}

func (s *Service) dropPGVectorPhysicalDeletion(
	ctx context.Context,
	metadataTx pgx.Tx,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	intent pgVectorDeletionIntent,
) error {
	if s.vectorDB == s.db {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, metadataTx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, metadataTx, intent.Bucket, intent.Index); err != nil {
			return err
		}
		return s.dropPGVectorPhysicalDeletionTx(ctx, metadataTx, expectedPhysicalDatabase, intent)
	}

	err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, tx, intent.Bucket, intent.Index); err != nil {
			return err
		}
		return s.dropPGVectorPhysicalDeletionTx(ctx, tx, expectedPhysicalDatabase, intent)
	})
	if err == nil {
		return nil
	}

	// A DROP COMMIT acknowledgement may be lost. Inspect from a fresh,
	// cancellation-independent transaction. Absence is success; a different OID
	// is a newer physical generation and must never be dropped by this intent.
	recheckCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var currentOID int64
	recheckErr := s.runPGVectorPhysicalTx(recheckCtx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(recheckCtx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(recheckCtx, tx, intent.Bucket, intent.Index); err != nil {
			return err
		}
		if err := verifyPGVectorDeletionDatabaseIdentityTx(recheckCtx, tx, intent.PhysicalDatabaseID, intent.PhysicalDatabaseName); err != nil {
			return err
		}
		var err error
		currentOID, err = s.pgVectorPhysicalRelationOIDTx(recheckCtx, tx, intent.Bucket, intent.Index)
		return err
	})
	if recheckErr != nil {
		return errors.Join(normalizePGVectorError(err, intent.Index), fmt.Errorf("recheck ambiguous pgvector drop: %w", recheckErr))
	}
	if currentOID == 0 {
		return nil
	}
	if intent.PhysicalRelationOID == 0 || currentOID != intent.PhysicalRelationOID {
		return fmt.Errorf("%w: refusing to drop a changed pgvector physical generation", ErrProviderFailure)
	}
	return normalizePGVectorError(err, intent.Index)
}

func (s *Service) dropPGVectorPhysicalDeletionTx(
	ctx context.Context,
	tx pgx.Tx,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	intent pgVectorDeletionIntent,
) error {
	if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
		return err
	}
	if err := verifyPGVectorDeletionDatabaseIdentityTx(ctx, tx, intent.PhysicalDatabaseID, intent.PhysicalDatabaseName); err != nil {
		return err
	}
	currentOID, err := s.pgVectorPhysicalRelationOIDTx(ctx, tx, intent.Bucket, intent.Index)
	if err != nil {
		return err
	}
	if currentOID == 0 {
		return nil
	}
	if intent.PhysicalRelationOID == 0 || currentOID != intent.PhysicalRelationOID {
		return fmt.Errorf("%w: refusing to drop a changed pgvector physical generation", ErrProviderFailure)
	}
	_, err = tx.Exec(ctx, "drop table "+pgx.Identifier{"storage_vectors", intent.PhysicalTable}.Sanitize())
	return normalizePGVectorError(err, intent.Index)
}

func (s *Service) dropExternalPGVectorPhysicalIndex(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	bucket, index string,
) error {
	err := s.runPGVectorPhysicalTx(ctx, func(tx pgx.Tx) error {
		if err := verifyPGVectorPhysicalDatabaseReferenceTx(ctx, tx, expectedPhysicalDatabase); err != nil {
			return err
		}
		if err := lockExternalPGVectorPhysicalTx(ctx, tx, bucket, index); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "drop table if exists "+s.pgVectorTableIdentifier(bucket, index))
		return err
	})
	if err == nil {
		return nil
	}
	// DROP may also commit and lose its acknowledgement. Absence from a fresh
	// transaction is authoritative and lets the metadata delete proceed.
	recheckCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	state, _, inspectErr := s.inspectExternalPGVectorPhysicalIndexAgainst(
		recheckCtx, expectedPhysicalDatabase,
		Index{Bucket: bucket, Name: index, Dimension: 1, DistanceMetric: "cosine"},
	)
	if inspectErr != nil {
		return errors.Join(normalizePGVectorError(err, index), fmt.Errorf("recheck ambiguous pgvector drop: %w", inspectErr))
	}
	if state == pgVectorPhysicalAbsent {
		return nil
	}
	return normalizePGVectorError(err, index)
}

func (s *Service) pgVectorDeletionCommitLanded(ctx context.Context, intent pgVectorDeletionIntent) (bool, error) {
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	landed := false
	err := s.db.Super(checkCtx, func(tx pgx.Tx) error {
		if err := lockExternalPGVectorMetadataTx(checkCtx, tx, s.tenantID, intent.Bucket, intent.Index); err != nil {
			return err
		}
		currentIntent, pending, err := s.loadPGVectorDeletionIntentTx(checkCtx, tx, intent.Bucket, intent.Index)
		if err != nil {
			return err
		}
		if pending && currentIntent.IndexID == intent.IndexID {
			return nil
		}
		currentID, currentFound, err := currentPGVectorIndexIDTx(checkCtx, tx, intent.Bucket, intent.Index)
		if err != nil {
			return err
		}
		landed = !currentFound || currentID != intent.IndexID
		if !landed {
			return errors.New("pgvector deletion intent disappeared while its logical generation remains")
		}
		return nil
	})
	return landed, err
}

func (s *Service) releasePGVectorReservationTx(ctx context.Context, tx pgx.Tx, bucket, index string) error {
	resourceID := vectorResourceID(bucket, index)
	if _, err := tx.Exec(ctx, `delete from public.shard_reservation where tenant_id=$1 and kind=$2 and resource_id=$3`, s.tenantID, vectorResourceKind, resourceID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `update public.shard_slots set tenant_id=null,resource_id=null where tenant_id=$1 and resource_id=$2`, s.tenantID, resourceID)
	return err
}

func vectorResourceID(bucket, index string) string {
	return vectorResourceKind + "::" + bucket + "::" + index
}

func (s *Service) deletePGVectorItems(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	bucket, index string,
	keys []string,
) error {
	return s.runBoundPGVectorPhysicalTx(ctx, expectedPhysicalDatabase, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "delete from "+s.pgVectorTableIdentifier(bucket, index)+" where key=any($1)", keys)
		return err
	})
}

func (s *Service) putPGVector(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	index Index,
	items []encodedItem,
) error {
	table := s.pgVectorTableIdentifier(index.Bucket, index.Name)
	type upsertRow struct {
		Key       string          `json:"key"`
		Embedding string          `json:"embedding"`
		Metadata  json.RawMessage `json:"metadata"`
	}
	rows := make([]upsertRow, len(items))
	for i, input := range items {
		rows[i] = upsertRow{Key: input.item.Key, Embedding: string(input.data), Metadata: json.RawMessage(input.metadata)}
	}
	// Deterministic primary-key lock order prevents two overlapping bulk puts
	// from deadlocking. One recordset statement also avoids up to 500 round
	// trips per native-sized PutVectors request.
	sort.Slice(rows, func(i, j int) bool { return rows[i].Key < rows[j].Key })
	encoded, err := json.Marshal(rows)
	if err != nil {
		return ErrInvalid
	}
	return s.runBoundPGVectorPhysicalTx(ctx, expectedPhysicalDatabase, func(tx pgx.Tx) error {
		query := fmt.Sprintf(`insert into %s(key,embedding,metadata)
			select key,embedding::public.halfvec,metadata
			from jsonb_to_recordset($1::jsonb) as input(key text,embedding text,metadata jsonb)
			on conflict(key) do update set embedding=excluded.embedding,metadata=excluded.metadata`, table)
		_, err := tx.Exec(ctx, query, encoded)
		return err
	})
}

func (s *Service) readPGVectorList(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	bucket, index, token string,
	limit, segmentCount, segmentIndex int,
	includeData, includeMetadata bool,
) ([]Item, error) {
	query := "select " + vectorItemProjection("embedding::text", includeData, includeMetadata) + " from " + s.pgVectorTableIdentifier(bucket, index) + " where key>$1"
	args := []any{token}
	if segmentCount > 0 {
		query += ` and mod(abs(hashtext(key)::bigint),$2::bigint)=$3::bigint order by key limit $4`
		args = append(args, segmentCount, segmentIndex, limit+1)
	} else {
		query += ` order by key limit $2`
		args = append(args, limit+1)
	}
	return s.readPGVector(ctx, expectedPhysicalDatabase, query, includeData, includeMetadata, args...)
}

func (s *Service) readPGVectorKeys(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	bucket, index string,
	keys []string,
	includeData, includeMetadata bool,
) ([]Item, error) {
	query := "select " + vectorItemProjection("embedding::text", includeData, includeMetadata) + " from " + s.pgVectorTableIdentifier(bucket, index) + " where key=any($1) order by key"
	return s.readPGVector(ctx, expectedPhysicalDatabase, query, includeData, includeMetadata, keys)
}

func (s *Service) readPGVector(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	query string,
	includeData, includeMetadata bool,
	args ...any,
) ([]Item, error) {
	output := []Item{}
	err := s.runBoundPGVectorPhysicalTx(ctx, expectedPhysicalDatabase, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item Item
			var data string
			var metadata []byte
			targets := []any{&item.Key}
			if includeData {
				targets = append(targets, &data)
			}
			if includeMetadata {
				targets = append(targets, &metadata)
			}
			if err := rows.Scan(targets...); err != nil {
				return err
			}
			if includeData {
				if err := json.Unmarshal([]byte(data), &item.Data); err != nil {
					return err
				}
			}
			if includeMetadata {
				if err := json.Unmarshal(metadata, &item.Metadata); err != nil {
					return err
				}
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	return output, err
}

func (s *Service) queryPGVector(
	ctx context.Context,
	expectedPhysicalDatabase pgVectorPhysicalDatabaseReference,
	index Index,
	queryVector []float64,
	filter map[string]any,
	topK int,
	includeMetadata, includeDistance bool,
) ([]Item, error) {
	encoded, err := jsonBytes(queryVector)
	if err != nil {
		return nil, ErrInvalid
	}
	args := []any{string(encoded)}
	predicate := "true"
	if filter != nil {
		predicate, err = pgVectorFilterSQL(filter, &args)
		if err != nil {
			return nil, err
		}
	}
	operator := "<=>"
	if index.DistanceMetric == "euclidean" {
		operator = "<->"
	}
	args = append(args, topK)
	limitPlaceholder := fmt.Sprintf("$%d", len(args))
	table := s.pgVectorTableIdentifier(index.Bucket, index.Name)
	query := pgVectorOrderedANNQuery(table, predicate, operator, limitPlaceholder, includeMetadata, includeDistance)
	output := []Item{}
	err = s.runBoundPGVectorPhysicalTx(ctx, expectedPhysicalDatabase, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select set_config('hnsw.ef_search',$1,true)`, strconv.Itoa(pgVectorHNSWEfSearch(topK))); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item Item
			var metadata []byte
			var distance float64
			targets := []any{&item.Key}
			if includeMetadata {
				targets = append(targets, &metadata)
			}
			if includeDistance {
				targets = append(targets, &distance)
			}
			if err := rows.Scan(targets...); err != nil {
				return err
			}
			if includeMetadata {
				if err := json.Unmarshal(metadata, &item.Metadata); err != nil {
					return err
				}
			}
			if includeDistance {
				item.Distance = &distance
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	return output, err
}

func pgVectorQueryProjection(operator string, includeMetadata, includeDistance bool) string {
	columns := []string{"key"}
	if includeMetadata {
		columns = append(columns, "metadata")
	}
	if includeDistance {
		columns = append(columns, fmt.Sprintf("(embedding %s $1::public.halfvec)::double precision as distance", operator))
	}
	return strings.Join(columns, ",")
}

// pgVectorOrderedANNQuery keeps the HNSW-compatible distance-only ordering in
// the materialized candidate scan, then orders the bounded result by the
// distance returned to callers. pgvector's approximate access method may emit
// candidates in a slightly different order than the distance expression
// evaluated from the heap tuple. The outer sort makes the API contract stable
// without turning the complete index scan into a distance+key sort. Key is the
// deterministic secondary order for equal returned distances.
func pgVectorOrderedANNQuery(table, predicate, operator, limitPlaceholder string, includeMetadata, includeDistance bool) string {
	candidates := pgVectorQueryProjection(operator, includeMetadata, true)
	result := []string{"key"}
	if includeMetadata {
		result = append(result, "metadata")
	}
	if includeDistance {
		result = append(result, "distance")
	}
	return fmt.Sprintf(`with nearest as materialized (
		select %s from %s where %s
		order by embedding %s $1::public.halfvec limit %s
	)
	select %s from nearest order by distance,key`,
		candidates, table, predicate, operator, limitPlaceholder, strings.Join(result, ","))
}

func normalizePGVectorError(err error, resource string) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return &NotFoundError{Name: resource}
	}
	return err
}

// pgVectorFilterSQL compiles the already-validated filter language to
// parameterized JSONB predicates. It preserves the scalar-or-array equality
// semantics used by the native adapter without interpolating metadata keys or
// values into SQL.
func pgVectorFilterSQL(filter map[string]any, args *[]any) (string, error) {
	if raw, ok := filter["$and"]; ok {
		children, _ := asAnySlice(raw)
		parts := make([]string, 0, len(children))
		for _, child := range children {
			part, err := pgVectorFilterSQL(child.(map[string]any), args)
			if err != nil {
				return "", err
			}
			parts = append(parts, "("+part+")")
		}
		return strings.Join(parts, " and "), nil
	}
	if raw, ok := filter["$or"]; ok {
		children, _ := asAnySlice(raw)
		parts := make([]string, 0, len(children))
		for _, child := range children {
			part, err := pgVectorFilterSQL(child.(map[string]any), args)
			if err != nil {
				return "", err
			}
			parts = append(parts, "("+part+")")
		}
		return strings.Join(parts, " or "), nil
	}
	fields := make([]string, 0, len(filter))
	for field := range filter {
		fields = append(fields, field)
	}
	// Stable SQL makes diagnostics and prepared-statement behavior repeatable.
	sortStrings(fields)
	parts := make([]string, 0, len(fields))
	for _, field := range fields {
		part, err := pgVectorFieldSQL(field, filter[field], args)
		if err != nil {
			return "", err
		}
		parts = append(parts, "("+part+")")
	}
	return strings.Join(parts, " and "), nil
}

func pgVectorFieldSQL(field string, condition any, args *[]any) (string, error) {
	*args = append(*args, field)
	fieldParameter := fmt.Sprintf("$%d", len(*args))
	operators, isOperators := condition.(map[string]any)
	if !isOperators {
		return pgVectorEqualitySQL(fieldParameter, condition, args), nil
	}
	names := make([]string, 0, len(operators))
	for name := range operators {
		names = append(names, name)
	}
	sortStrings(names)
	parts := make([]string, 0, len(names))
	for _, operator := range names {
		value := operators[operator]
		switch operator {
		case "$exists":
			clause := "metadata ? " + fieldParameter
			if !value.(bool) {
				clause = "not (" + clause + ")"
			}
			parts = append(parts, clause)
		case "$eq", "$ne":
			clause := pgVectorEqualitySQL(fieldParameter, value, args)
			if operator == "$ne" {
				clause = "metadata ? " + fieldParameter + " and not (" + clause + ")"
			}
			parts = append(parts, clause)
		case "$in", "$nin":
			values, _ := asAnySlice(value)
			choices := make([]string, 0, len(values))
			for _, choice := range values {
				choices = append(choices, "("+pgVectorEqualitySQL(fieldParameter, choice, args)+")")
			}
			clause := strings.Join(choices, " or ")
			if operator == "$nin" {
				clause = "metadata ? " + fieldParameter + " and not (" + clause + ")"
			}
			parts = append(parts, clause)
		case "$gt", "$gte", "$lt", "$lte":
			comparison := map[string]string{"$gt": ">", "$gte": ">=", "$lt": "<", "$lte": "<="}[operator]
			numeric, _ := number(value)
			*args = append(*args, strconv.FormatFloat(numeric, 'g', -1, 64))
			valueParameter := fmt.Sprintf("$%d", len(*args))
			parts = append(parts, fmt.Sprintf(`case when jsonb_typeof(metadata->%s)='number' then (metadata->>%s)::numeric %s %s::numeric else false end`, fieldParameter, fieldParameter, comparison, valueParameter))
		default:
			return "", ErrInvalid
		}
	}
	return strings.Join(parts, " and "), nil
}

func pgVectorEqualitySQL(fieldParameter string, value any, args *[]any) string {
	// Native pgvector intentionally compares the textual JSON representation:
	// scalar true and string "true" (and the same values inside arrays) share
	// the S3 Vectors filter behavior.
	*args = append(*args, primitiveText(value))
	valueParameter := fmt.Sprintf("$%d", len(*args))
	return fmt.Sprintf(`metadata ? %s and ((metadata->>%s)=%s or exists (select 1 from jsonb_array_elements(case when jsonb_typeof(metadata->%s)='array' then metadata->%s else '[]'::jsonb end) element where element#>>'{}'=%s))`, fieldParameter, fieldParameter, valueParameter, fieldParameter, fieldParameter, valueParameter)
}

func sortStrings(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}
