package server

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

func TestAutomaticTenantMigrationUpgradesOnlyAuditedV10WithRecoveryApprovalIntegration(t *testing.T) {
	controlDB, _ := newDisposableAdminDatabase(t)
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	tenantDB, tenantURL := newDisposableAdminDatabase(t)
	if err := tenantDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v10',status='COMPLETED'
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at
) values('go-storage','sha256:server-v10-source','go-storage-bootstrap-v9','go-storage-bootstrap-v10','COMPLETED',now())`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const encryptionKey = "tenant-v10-upgrade-integration-key"
	tenantID := "tenant-v10-upgrade-" + uuid.NewString()
	cfg := config.Config{
		MultiTenant:                      true,
		EncryptionKey:                    encryptionKey,
		DBMigrationBackupReference:       "tenant-fleet-pitr-20260907",
		DBMigrationAcknowledgeNoRollback: true,
	}
	admin := NewAdmin(cfg, storage.New(controlDB, nil, "default"))
	body := map[string]any{
		"anonKey": "anon", "databaseUrl": tenantURL,
		"jwtSecret": "jwt", "serviceKey": "service",
	}
	if err := admin.writeNativeTenant(t.Context(), tenantID, body, false); err != nil {
		t.Fatal(err)
	}
	if err := admin.migrateTenantNow(t.Context(), tenantID); err != nil {
		t.Fatalf("approved v10 tenant upgrade: %v", err)
	}
	if err := tenantDB.RequireCurrentBootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	var backup, status string
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(backup_reference,''),status
from storage.go_storage_migration_history
where target_version=$1 and source_version='go-storage-bootstrap-v10'
order by updated_at desc limit 1`, database.CurrentBootstrapVersion).Scan(&backup, &status)
	}); err != nil {
		t.Fatal(err)
	}
	if backup != cfg.DBMigrationBackupReference || status != "COMPLETED" {
		t.Fatalf("v10 migration audit = backup %q status %q", backup, status)
	}

}

func TestTenantMigrationRejectsDatabasePoolTargetMismatchIntegration(t *testing.T) {
	controlDB, _ := newDisposableAdminDatabase(t)
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	directDB, directURL := newDisposableAdminDatabase(t)
	if err := directDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	otherDB, otherURL := newDisposableAdminDatabase(t)
	if err := otherDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Simulate a restored clone which inherited the stable UUID. Database name
	// and the live advisory-lock challenge must still reject it.
	directIdentity, err := directDB.StorageDatabaseIdentity(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := otherDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, updateErr := tx.Exec(t.Context(), `update storage.go_storage_database_identity set id=$1 where singleton=true`, directIdentity)
		return updateErr
	}); err != nil {
		t.Fatal(err)
	}

	const encryptionKey = "tenant-database-identity-integration-key"
	admin := NewAdmin(config.Config{MultiTenant: true, EncryptionKey: encryptionKey}, storage.New(controlDB, nil, "default"))
	body := func(poolURL string) map[string]any {
		return map[string]any{
			"anonKey": "anon", "databaseUrl": directURL, "databasePoolUrl": poolURL,
			"jwtSecret": "jwt", "serviceKey": "service",
		}
	}

	mismatchTenant := "identity-mismatch-" + uuid.NewString()
	if err := admin.writeNativeTenant(t.Context(), mismatchTenant, body(otherURL), false); err != nil {
		t.Fatal(err)
	}
	if err := admin.migrateTenantNow(t.Context(), mismatchTenant); err == nil || !strings.Contains(err.Error(), "does not resolve") {
		t.Fatalf("mismatched runtime pool migration = %v", err)
	}

	matchingTenant := "identity-match-" + uuid.NewString()
	matchingPoolURL := directURL + "&application_name=go_storage_identity_test"
	if err := admin.writeNativeTenant(t.Context(), matchingTenant, body(matchingPoolURL), false); err != nil {
		t.Fatal(err)
	}
	if err := admin.migrateTenantNow(t.Context(), matchingTenant); err != nil {
		t.Fatalf("same database through alternate pool URL: %v", err)
	}
}

func TestTenantMigrationProvisionsPGVectorBeforeCompletedIntegration(t *testing.T) {
	controlDB, _ := newDisposableAdminDatabase(t)
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	tenantDB, tenantURL := newDisposableAdminDatabase(t)
	const encryptionKey = "tenant-vector-migration-integration-key"
	tenantID := "tenant-vector-migration-" + uuid.NewString()
	cfg := config.Config{
		MultiTenant:                  true,
		EncryptionKey:                encryptionKey,
		VectorBucketProvider:         string(vector.BackendPGVector),
		VectorStoreMigrationsEnabled: true,
	}
	admin := NewAdmin(cfg, storage.New(controlDB, nil, "default"))
	body := map[string]any{
		"anonKey": "anon", "databaseUrl": tenantURL,
		"jwtSecret": "jwt", "serviceKey": "service",
		"features": map[string]any{
			"vectorBuckets": map[string]any{"enabled": true, "maxBuckets": 10, "maxIndexes": 10},
		},
	}
	if err := admin.writeNativeTenant(t.Context(), tenantID, body, false); err != nil {
		t.Fatal(err)
	}
	if err := admin.migrateTenantNow(t.Context(), tenantID); err != nil {
		t.Fatalf("migrate vector-enabled tenant: %v", err)
	}

	var status, version string
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(migrations_status,''),coalesce(migrations_version,'') from public.tenants where id=$1`, tenantID).Scan(&status, &version)
	}); err != nil {
		t.Fatal(err)
	}
	if status != "COMPLETED" || version != database.CurrentBootstrapVersion {
		t.Fatalf("tenant migration state published before full lifecycle: status=%q version=%q", status, version)
	}
	var physicalReady bool
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
			to_regnamespace('storage_vectors') is not null and
			to_regtype('public.halfvec') is not null and
			exists(select 1 from pg_extension where extname='vector')`).Scan(&physicalReady)
	}); err != nil {
		t.Fatal(err)
	}
	if !physicalReady {
		t.Fatal("tenant migration was marked COMPLETED without pgvector physical schema")
	}

	// Production request processes keep VECTOR_STORE_MIGRATIONS_ENABLED=false.
	// The first request-side service must therefore be Ready without DDL.
	runtime := vector.NewWithOptions(tenantDB, vector.Options{
		Backend:          vector.BackendPGVector,
		TenantID:         tenantID,
		MaxBuckets:       10,
		MaxIndexes:       10,
		LimitsConfigured: true,
		StoreMigrations:  false,
		VectorDB:         tenantDB,
		CoordinationDB:   tenantDB,
		MultiTenant:      true,
	})
	if err := runtime.Ready(t.Context()); err != nil {
		t.Fatalf("runtime Ready with migrations disabled: %v", err)
	}
	bucket, index := "migration-vector-bucket", "migration-vector-index"
	if err := runtime.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	if err := runtime.CreateIndex(t.Context(), vector.Index{Bucket: bucket, Name: index, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("first runtime vector index after fleet migration: %v", err)
	}
	if err := runtime.Put(t.Context(), bucket, index, []vector.Item{{Key: "ready", Data: []float64{1, 0}}}); err != nil {
		t.Fatalf("first runtime vector write after fleet migration: %v", err)
	}
	if err := runtime.DeleteIndex(t.Context(), bucket, index); err != nil {
		t.Fatal(err)
	}
	if err := runtime.DeleteBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
}
