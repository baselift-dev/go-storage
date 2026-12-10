package database

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// This test creates and drops its own PostgreSQL database. The configured
// user must have CREATEDB; no object in GO_STORAGE_TEST_DATABASE_URL itself is
// modified.
func TestBootstrapUpgradesAuditedGoOwnedIcebergPre0023Integration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("initial Go-owned Bootstrap() = %v", err)
	}

	namespaceA := uuid.MustParse("00000000-0000-4000-8000-000000000101")
	namespaceB := uuid.MustParse("00000000-0000-4000-8000-000000000102")
	tableA := uuid.MustParse("00000000-0000-4000-8000-000000000201")
	tableB := uuid.MustParse("00000000-0000-4000-8000-000000000202")
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
create extension if not exists pgcrypto;
drop table public.iceberg_tables;
drop table public.iceberg_namespaces;
drop table public.iceberg_catalogs;
create table public.iceberg_catalogs (
  id text not null,
  tenant_id text not null,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now(),
  primary key(id,tenant_id)
);
create table public.iceberg_namespaces (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null,
  bucket_id text not null,
  name text collate "C" not null,
  metadata jsonb not null default '{}',
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index idx_iceberg_namespaces_bucket_id
  on public.iceberg_namespaces(tenant_id,bucket_id,name);
create table public.iceberg_tables (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null,
  namespace_id uuid not null references public.iceberg_namespaces(id) on delete restrict,
  bucket_id text not null,
  name text collate "C" not null,
  location text not null,
  remote_table_id text,
  shard_key text,
  shard_id bigint,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);
create unique index idx_iceberg_tables_tenant_namespace_id
  on public.iceberg_tables(tenant_id,namespace_id,name);
create unique index idx_iceberg_tables_tenant_location
  on public.iceberg_tables(tenant_id,location);
create unique index idx_iceberg_tables_location
	  on public.iceberg_tables(location);
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v10',status='COMPLETED'
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at
) values('go-storage','sha256:audited-pre0023-source','go-storage-bootstrap-v9','go-storage-bootstrap-v10','COMPLETED',now())
on conflict(source_fingerprint,target_version) do update set status='COMPLETED',completed_at=now()`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.iceberg_catalogs(id,tenant_id,created_at,updated_at) values
  ('shared-catalog','tenant-a','2024-01-02T03:04:05Z','2024-01-03T03:04:05Z'),
	  ('shared-catalog','tenant-b','2024-02-02T03:04:05Z','2024-02-03T03:04:05Z')`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.iceberg_namespaces(id,tenant_id,bucket_id,name,metadata) values
  ($1,'tenant-a','shared-catalog','namespace-a','{"source":"tenant-a"}'),
	  ($2,'tenant-b','shared-catalog','namespace-b','{"source":"tenant-b"}')`, namespaceA, namespaceB); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into public.iceberg_tables(
  id,tenant_id,namespace_id,bucket_id,name,location,remote_table_id,shard_key,shard_id
) values
	  ($3,'tenant-a',$1,'shared-catalog','table-a','s3://tenant-a/table-a','remote-a','shard-a',11),
	  ($4,'tenant-b',$2,'shared-catalog','table-b','s3://tenant-b/table-b','remote-b','shard-b',12)`,
			namespaceA, namespaceB, tableA, tableB)
		return err
	}); err != nil {
		t.Fatalf("create audited Go-owned pre-0023 fixture: %v", err)
	}

	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() upgrading audited Go-owned pre-0023 schema: %v", err)
	}
	assertIcebergControlACLs(t, db)

	catalogIDs := assertPre0023DataPreserved(t, db, namespaceA, namespaceB, tableA, tableB)
	assertPre0023NativeConstraints(t, db)

	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("second Bootstrap() after pre-0023 upgrade: %v", err)
	}
	secondIDs := loadCatalogIDs(t, db)
	for tenant, firstID := range catalogIDs {
		if got := secondIDs[tenant]; got != firstID {
			t.Fatalf("catalog UUID changed on Bootstrap rerun for %s: %s -> %s", tenant, firstID, got)
		}
	}
	assertPre0023DataPreserved(t, db, namespaceA, namespaceB, tableA, tableB)
	assertPre0023NativeConstraints(t, db)
	assertIcebergControlACLs(t, db)

	expectMigrationConstraintError(t, db, "active catalog name uniqueness", func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(tenant_id,name) values('tenant-a','shared-catalog')`)
		return err
	})
	expectMigrationConstraintError(t, db, "namespace catalog_id not null", func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.iceberg_namespaces(tenant_id,bucket_name,catalog_id,name)
values('tenant-a','shared-catalog',null,'invalid-null')`)
		return err
	})
	expectMigrationConstraintError(t, db, "namespace catalog_id foreign key", func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.iceberg_namespaces(tenant_id,bucket_name,catalog_id,name)
values('tenant-a','missing',$1,'invalid-fk')`, uuid.New())
		return err
	})
	expectMigrationConstraintError(t, db, "namespace delete restrict", func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from public.iceberg_namespaces where id=$1`, namespaceA)
		return err
	})

	assertCatalogCascadeActions(t, db)
}

func assertIcebergControlACLs(t *testing.T, db *Pool) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var controlTable, controlSequence, dataTable bool
		if err := tx.QueryRow(t.Context(), `
select has_table_privilege('service_role','public.iceberg_catalogs','select,insert,update,delete'),
       has_sequence_privilege('service_role','public.shard_id_seq','usage,select'),
       has_table_privilege('service_role','storage.objects','select,insert,update,delete')`).
			Scan(&controlTable, &controlSequence, &dataTable); err != nil {
			return err
		}
		if controlTable || controlSequence {
			t.Fatalf("JWT service_role retains control-plane ACLs: table=%v sequence=%v", controlTable, controlSequence)
		}
		if !dataTable {
			t.Fatal("JWT service_role lost required storage.objects data-plane ACLs")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertPre0023DataPreserved(t *testing.T, db *Pool, namespaceA, namespaceB, tableA, tableB uuid.UUID) map[string]uuid.UUID {
	t.Helper()
	catalogIDs := loadCatalogIDs(t, db)
	if len(catalogIDs) != 2 || catalogIDs["tenant-a"] == uuid.Nil || catalogIDs["tenant-b"] == uuid.Nil {
		t.Fatalf("migrated catalogs = %#v, want one UUID for each tenant", catalogIDs)
	}
	if catalogIDs["tenant-a"] == catalogIDs["tenant-b"] {
		t.Fatalf("same-name catalogs received the same UUID: %s", catalogIDs["tenant-a"])
	}

	err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var preservedCatalogs int
		if err := tx.QueryRow(t.Context(), `
select count(*) from public.iceberg_catalogs
where name='shared-catalog' and (
  (tenant_id='tenant-a' and created_at='2024-01-02T03:04:05Z' and updated_at='2024-01-03T03:04:05Z')
  or (tenant_id='tenant-b' and created_at='2024-02-02T03:04:05Z' and updated_at='2024-02-03T03:04:05Z')
)`).Scan(&preservedCatalogs); err != nil {
			return err
		}
		if preservedCatalogs != 2 {
			t.Fatalf("preserved catalog timestamps = %d rows, want 2", preservedCatalogs)
		}
		for _, expected := range []struct {
			tenant, namespaceName, metadataSource, tableName, location, remoteID, shardKey string
			namespaceID, tableID                                                           uuid.UUID
			shardID                                                                        int64
		}{
			{"tenant-a", "namespace-a", "tenant-a", "table-a", "s3://tenant-a/table-a", "remote-a", "shard-a", namespaceA, tableA, 11},
			{"tenant-b", "namespace-b", "tenant-b", "table-b", "s3://tenant-b/table-b", "remote-b", "shard-b", namespaceB, tableB, 12},
		} {
			var gotNamespaceID, gotNamespaceCatalog, gotTableID, gotTableCatalog, gotTableNamespace uuid.UUID
			var bucketName, metadataSource, tableBucket, tableName, location, remoteID, shardKey string
			var shardID int64
			if err := tx.QueryRow(t.Context(), `
select id,catalog_id,bucket_name,metadata->>'source'
from public.iceberg_namespaces where tenant_id=$1 and name=$2`, expected.tenant, expected.namespaceName).
				Scan(&gotNamespaceID, &gotNamespaceCatalog, &bucketName, &metadataSource); err != nil {
				return err
			}
			if gotNamespaceID != expected.namespaceID || gotNamespaceCatalog != catalogIDs[expected.tenant] ||
				bucketName != "shared-catalog" || metadataSource != expected.metadataSource {
				t.Fatalf("migrated namespace for %s = (%s,%s,%q,%q)", expected.tenant,
					gotNamespaceID, gotNamespaceCatalog, bucketName, metadataSource)
			}
			if err := tx.QueryRow(t.Context(), `
select id,catalog_id,namespace_id,bucket_name,name,location,remote_table_id,shard_key,shard_id
from public.iceberg_tables where tenant_id=$1 and name=$2`, expected.tenant, expected.tableName).
				Scan(&gotTableID, &gotTableCatalog, &gotTableNamespace, &tableBucket, &tableName,
					&location, &remoteID, &shardKey, &shardID); err != nil {
				return err
			}
			if gotTableID != expected.tableID || gotTableCatalog != catalogIDs[expected.tenant] ||
				gotTableNamespace != expected.namespaceID || tableBucket != "shared-catalog" ||
				tableName != expected.tableName || location != expected.location || remoteID != expected.remoteID ||
				shardKey != expected.shardKey || shardID != expected.shardID {
				t.Fatalf("migrated table for %s was not preserved", expected.tenant)
			}
		}
		var oldColumns int
		if err := tx.QueryRow(t.Context(), `
select count(*) from information_schema.columns
where table_schema='public'
  and ((table_name='iceberg_namespaces' and column_name='bucket_id')
	    or (table_name='iceberg_tables' and column_name='bucket_id'))`).Scan(&oldColumns); err != nil {
			return err
		}
		if oldColumns != 0 {
			t.Fatalf("legacy bucket_id columns remaining = %d, want 0", oldColumns)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return catalogIDs
}

func loadCatalogIDs(t *testing.T, db *Pool) map[string]uuid.UUID {
	t.Helper()
	result := map[string]uuid.UUID{}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(t.Context(), `select tenant_id,id from public.iceberg_catalogs where name='shared-catalog' order by tenant_id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenant string
			var id uuid.UUID
			if err := rows.Scan(&tenant, &id); err != nil {
				return err
			}
			result[tenant] = id
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	return result
}

func assertPre0023NativeConstraints(t *testing.T, db *Pool) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		for _, column := range []struct {
			table, name, dataType string
		}{
			{"iceberg_catalogs", "id", "uuid"},
			{"iceberg_catalogs", "name", "text"},
			{"iceberg_namespaces", "catalog_id", "uuid"},
			{"iceberg_namespaces", "bucket_name", "text"},
			{"iceberg_tables", "catalog_id", "uuid"},
			{"iceberg_tables", "bucket_name", "text"},
		} {
			var dataType, nullable string
			if err := tx.QueryRow(t.Context(), `
select udt_name,is_nullable from information_schema.columns
where table_schema='public' and table_name=$1 and column_name=$2`, column.table, column.name).
				Scan(&dataType, &nullable); err != nil {
				return err
			}
			if dataType != column.dataType || nullable != "NO" {
				t.Fatalf("%s.%s = type %s nullable %s, want %s NOT NULL", column.table, column.name, dataType, nullable, column.dataType)
			}
		}
		for _, constraint := range []struct {
			table, name, referenced, deleteAction, updateAction string
		}{
			{"iceberg_namespaces", "iceberg_namespaces_catalog_id_fkey", "iceberg_catalogs", "c", "c"},
			{"iceberg_tables", "iceberg_tables_catalog_id_fkey", "iceberg_catalogs", "c", "c"},
			{"iceberg_tables", "iceberg_tables_namespace_id_fkey", "iceberg_namespaces", "r", "a"},
		} {
			var referenced, deleteAction, updateAction string
			if err := tx.QueryRow(t.Context(), `
select referenced.relname,c.confdeltype::text,c.confupdtype::text
from pg_constraint c join pg_class referenced on referenced.oid=c.confrelid
where c.conrelid=('public.' || $1)::regclass and c.conname=$2`, constraint.table, constraint.name).
				Scan(&referenced, &deleteAction, &updateAction); err != nil {
				return err
			}
			if referenced != constraint.referenced || deleteAction != constraint.deleteAction || updateAction != constraint.updateAction {
				t.Fatalf("constraint %s = ref:%s delete:%s update:%s", constraint.name, referenced, deleteAction, updateAction)
			}
		}
		var indexes int
		if err := tx.QueryRow(t.Context(), `
select count(*) from pg_indexes where schemaname='public' and indexname=any($1::text[])`, []string{
			"iceberg_catalogs_unique_name_idx",
			"iceberg_catalogs_name_deleted_at_idx",
			"idx_iceberg_namespaces_bucket_id",
			"idx_iceberg_tables_tenant_namespace_id",
			"idx_iceberg_tables_tenant_location",
			"idx_iceberg_tables_location",
		}).Scan(&indexes); err != nil {
			return err
		}
		if indexes != 6 {
			t.Fatalf("native pre-0023 replacement indexes = %d, want 6", indexes)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertCatalogCascadeActions(t *testing.T, db *Pool) {
	t.Helper()
	catalogID := uuid.New()
	nextCatalogID := uuid.New()
	namespaceID := uuid.New()
	tableID := uuid.New()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(id,tenant_id,name) values($1,'cascade-tenant','cascade-catalog')`, catalogID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.iceberg_namespaces(id,tenant_id,bucket_name,catalog_id,name)
values($1,'cascade-tenant','cascade-catalog',$2,'cascade-namespace')`, namespaceID, catalogID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.iceberg_tables(id,tenant_id,namespace_id,catalog_id,bucket_name,name,location)
values($1,'cascade-tenant',$2,$3,'cascade-catalog','cascade-table','s3://cascade/table')`, tableID, namespaceID, catalogID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `update public.iceberg_catalogs set id=$1 where id=$2`, nextCatalogID, catalogID); err != nil {
			return err
		}
		var namespaceCatalog, tableCatalog uuid.UUID
		if err := tx.QueryRow(t.Context(), `select catalog_id from public.iceberg_namespaces where id=$1`, namespaceID).Scan(&namespaceCatalog); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select catalog_id from public.iceberg_tables where id=$1`, tableID).Scan(&tableCatalog); err != nil {
			return err
		}
		if namespaceCatalog != nextCatalogID || tableCatalog != nextCatalogID {
			t.Fatalf("catalog ON UPDATE CASCADE = namespace:%s table:%s, want %s", namespaceCatalog, tableCatalog, nextCatalogID)
		}
		if _, err := tx.Exec(t.Context(), `delete from public.iceberg_catalogs where id=$1`, nextCatalogID); err != nil {
			return err
		}
		var remaining int
		if err := tx.QueryRow(t.Context(), `
select (select count(*) from public.iceberg_namespaces where id=$1)
     + (select count(*) from public.iceberg_tables where id=$2)`, namespaceID, tableID).Scan(&remaining); err != nil {
			return err
		}
		if remaining != 0 {
			t.Fatalf("catalog ON DELETE CASCADE left %d resource rows", remaining)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func expectMigrationConstraintError(t *testing.T, db *Pool, name string, operation func(pgx.Tx) error) {
	t.Helper()
	if err := db.Super(t.Context(), operation); err == nil {
		t.Fatalf("%s unexpectedly succeeded", name)
	}
}

func newDisposableMigrationDatabase(t *testing.T) *Pool {
	t.Helper()
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	baseConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse GO_STORAGE_TEST_DATABASE_URL: %v", err)
	}
	maintenanceConfig := baseConfig.Copy()
	maintenanceConfig.ConnConfig.Database = "postgres"
	maintenanceConfig.MaxConns = 1
	admin, err := pgxpool.NewWithConfig(t.Context(), maintenanceConfig)
	if err != nil {
		t.Fatalf("open maintenance database: %v", err)
	}
	if err := admin.Ping(t.Context()); err != nil {
		admin.Close()
		t.Fatalf("ping maintenance database: %v", err)
	}
	databaseName := "go_storage_iceberg_0023_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(t.Context(), "create database "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		admin.Close()
		t.Fatalf("create disposable database: %v", err)
	}
	targetConfig := baseConfig.Copy()
	targetConfig.ConnConfig.Database = databaseName
	target, err := pgxpool.NewWithConfig(t.Context(), targetConfig)
	if err != nil {
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("open disposable database: %v", err)
	}
	if err := target.Ping(t.Context()); err != nil {
		target.Close()
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("ping disposable database: %v", err)
	}
	t.Cleanup(func() {
		target.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = admin.Exec(ctx, `select pg_terminate_backend(pid) from pg_stat_activity where datname=$1`, databaseName)
		if _, err := admin.Exec(ctx, "drop database if exists "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
			t.Errorf("drop disposable database %s: %v", databaseName, err)
		}
		admin.Close()
	})
	return &Pool{pool: target}
}
