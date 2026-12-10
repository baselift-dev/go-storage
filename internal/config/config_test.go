package config

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLoadVectorProviderConfiguration(t *testing.T) {
	t.Setenv("VECTOR_BUCKET_PROVIDER", "")
	t.Setenv("VECTOR_S3_BUCKETS", "")
	t.Setenv("VECTOR_BUCKET_REGION", "")
	t.Setenv("VECTOR_BUCKET_ENDPOINT", "")
	t.Setenv("STORAGE_S3_REGION", "")
	t.Setenv("VECTOR_STORE_MIGRATIONS_ENABLED", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.VectorBucketProvider != "pgvector" || cfg.VectorStoreMigrationsEnabled {
		t.Fatalf("vector provider defaults = %q migrations=%t", cfg.VectorBucketProvider, cfg.VectorStoreMigrationsEnabled)
	}

	t.Setenv("VECTOR_BUCKET_PROVIDER", "jsonb")
	t.Setenv("VECTOR_STORE_MIGRATIONS_ENABLED", "true")
	cfg, err = Load()
	if err != nil || cfg.VectorBucketProvider != "jsonb" || !cfg.VectorStoreMigrationsEnabled {
		t.Fatalf("configured vector provider = %q migrations=%t error=%v", cfg.VectorBucketProvider, cfg.VectorStoreMigrationsEnabled, err)
	}

	t.Setenv("VECTOR_BUCKET_PROVIDER", "s3")
	t.Setenv("VECTOR_S3_BUCKETS", " vector-a,vector-b ")
	t.Setenv("VECTOR_BUCKET_REGION", "eu-west-1")
	t.Setenv("VECTOR_BUCKET_ENDPOINT", "http://vector.test/")
	cfg, err = Load()
	if err != nil || cfg.VectorBucketProvider != "s3" ||
		!reflect.DeepEqual(cfg.VectorS3Buckets, []string{"vector-a", "vector-b"}) ||
		cfg.VectorBucketRegion != "eu-west-1" || cfg.VectorBucketEndpoint != "http://vector.test" {
		t.Fatalf("configured S3 vector provider = %+v error=%v", cfg, err)
	}

	t.Setenv("VECTOR_BUCKET_PROVIDER", "unsupported")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted an unsupported VECTOR_BUCKET_PROVIDER")
	}
}

func TestLoadSingleTenantPGVectorDatabaseConfiguration(t *testing.T) {
	t.Setenv("MULTI_TENANT", "false")
	t.Setenv("VECTOR_BUCKET_PROVIDER", "pgvector")
	t.Setenv("VECTOR_ENABLED", "true")
	t.Setenv("VECTOR_DATABASE_URL", "")
	t.Setenv("VECTOR_DATABASE_CREATE", "")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "VECTOR_DATABASE_URL is required") {
		t.Fatalf("missing dedicated Vector database error = %v", err)
	}

	t.Setenv("VECTOR_DATABASE_URL", "postgresql://postgres:secret@db.example/postgres?sslmode=require")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.VectorDatabaseURL == "" || !cfg.VectorDatabaseCreate {
		t.Fatalf("Vector database defaults = URL:%q create:%t", cfg.VectorDatabaseURL, cfg.VectorDatabaseCreate)
	}

	t.Setenv("VECTOR_DATABASE_CREATE", "false")
	cfg, err = Load()
	if err != nil || cfg.VectorDatabaseCreate {
		t.Fatalf("VECTOR_DATABASE_CREATE=false = %t, error=%v", cfg.VectorDatabaseCreate, err)
	}

	t.Setenv("VECTOR_DATABASE_URL", "host=db dbname=postgres")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "absolute postgres") {
		t.Fatalf("invalid VECTOR_DATABASE_URL error = %v", err)
	}

	// Multitenant pgvector uses each tenant data database and must not require a
	// global Vector URL.
	t.Setenv("MULTI_TENANT", "true")
	t.Setenv("AUTH_ENCRYPTION_KEY", "test-encryption-key")
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", `^([^.]+)\.`)
	t.Setenv("VECTOR_DATABASE_URL", "")
	if _, err := Load(); err != nil {
		t.Fatalf("multitenant pgvector unexpectedly required VECTOR_DATABASE_URL: %v", err)
	}
}

func TestLoadDBBootstrapOnStartup(t *testing.T) {
	t.Setenv("DB_BOOTSTRAP_ON_STARTUP", "")
	t.Setenv("DB_BOOTSTRAP_REPAIR", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.DBBootstrapOnStartup {
		t.Fatal("DBBootstrapOnStartup = false, want development-compatible default true")
	}

	t.Setenv("DB_BOOTSTRAP_ON_STARTUP", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBBootstrapOnStartup {
		t.Fatal("DBBootstrapOnStartup = true after DB_BOOTSTRAP_ON_STARTUP=false")
	}
	if cfg.DBBootstrapRepair {
		t.Fatal("DBBootstrapRepair defaulted true")
	}

	t.Setenv("DB_BOOTSTRAP_REPAIR", "true")
	cfg, err = Load()
	if err != nil || !cfg.DBBootstrapRepair {
		t.Fatalf("DBBootstrapRepair = %v, err=%v", cfg.DBBootstrapRepair, err)
	}

	t.Setenv("DB_BOOTSTRAP_ON_STARTUP", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted invalid DB_BOOTSTRAP_ON_STARTUP")
	}

	t.Setenv("DB_BOOTSTRAP_ON_STARTUP", "false")
	t.Setenv("DB_BOOTSTRAP_REPAIR", "sometimes")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted invalid DB_BOOTSTRAP_REPAIR")
	}
}

func TestLoadMigrationRecoveryAcknowledgement(t *testing.T) {
	t.Setenv("DB_MIGRATION_SOURCE_FINGERPRINT", "sha256:source")
	t.Setenv("DB_MIGRATION_BACKUP_REFERENCE", "pitr-2026-09-07T05:00Z")
	t.Setenv("DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBMigrationSourceFingerprint != "sha256:source" || cfg.DBMigrationBackupReference != "pitr-2026-09-07T05:00Z" || !cfg.DBMigrationAcknowledgeNoRollback {
		t.Fatalf("migration recovery configuration = %q/%q/%t", cfg.DBMigrationSourceFingerprint, cfg.DBMigrationBackupReference, cfg.DBMigrationAcknowledgeNoRollback)
	}
	t.Setenv("DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK", "not-a-bool")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted invalid DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK")
	}
}

func TestLoadUsesNativeSingleTenantPhysicalPrefix(t *testing.T) {
	t.Setenv("PROJECT_REF", "")
	t.Setenv("TENANT_ID", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TenantID != "storage-single-tenant" {
		t.Fatalf("TenantID = %q", cfg.TenantID)
	}
	t.Setenv("TENANT_ID", "legacy-tenant")
	cfg, err = Load()
	if err != nil || cfg.TenantID != "legacy-tenant" {
		t.Fatalf("TENANT_ID alias = %q, err=%v", cfg.TenantID, err)
	}
	t.Setenv("PROJECT_REF", "project-ref")
	cfg, err = Load()
	if err != nil || cfg.TenantID != "project-ref" {
		t.Fatalf("PROJECT_REF precedence = %q, err=%v", cfg.TenantID, err)
	}
}

func TestLoadTenantQueueWorkerBounds(t *testing.T) {
	t.Setenv("PG_QUEUE_TENANT_BATCH_SIZE", "7")
	t.Setenv("PG_QUEUE_TENANT_JOB_LIMIT", "3")
	t.Setenv("PG_QUEUE_TENANT_CONCURRENCY", "5")
	t.Setenv("PG_QUEUE_TENANT_CONNECT_TIMEOUT", "750ms")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PGQueueTenantBatchSize != 7 || cfg.PGQueueTenantJobLimit != 3 ||
		cfg.PGQueueTenantConcurrency != 5 || cfg.PGQueueTenantConnectTimeout != 750*time.Millisecond {
		t.Fatalf("tenant queue bounds = %d/%d/%d/%s", cfg.PGQueueTenantBatchSize,
			cfg.PGQueueTenantJobLimit, cfg.PGQueueTenantConcurrency, cfg.PGQueueTenantConnectTimeout)
	}
}

func TestLoadPGQueueMaintenanceContract(t *testing.T) {
	t.Setenv("PG_QUEUE_ARCHIVE_COMPLETED_AFTER_SECONDS", "3600")
	t.Setenv("PG_QUEUE_DELETE_AFTER_DAYS", "4")
	t.Setenv("PG_QUEUE_DELETE_AFTER_HOURS", "7")
	t.Setenv("PG_QUEUE_RETENTION_DAYS", "6")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PGQueueArchiveCompletedAfterSeconds != 3600 || cfg.PGQueueDeleteAfterDays != 4 ||
		cfg.PGQueueDeleteAfterHours != 7 || cfg.PGQueueRetentionDays != 6 {
		t.Fatalf("queue maintenance config = archive:%d delete:%dd/%dh retention:%dd",
			cfg.PGQueueArchiveCompletedAfterSeconds, cfg.PGQueueDeleteAfterDays,
			cfg.PGQueueDeleteAfterHours, cfg.PGQueueRetentionDays)
	}

	for _, key := range []string{
		"PG_QUEUE_ARCHIVE_COMPLETED_AFTER_SECONDS", "PG_QUEUE_DELETE_AFTER_DAYS",
		"PG_QUEUE_RETENTION_DAYS",
	} {
		t.Run(key+" rejects zero", func(t *testing.T) {
			t.Setenv(key, "0")
			if _, err := Load(); err == nil {
				t.Fatalf("Load accepted %s=0", key)
			}
		})
	}

	// Native pg-boss treats an explicit zero-hour override as absent and falls
	// back to PG_QUEUE_DELETE_AFTER_DAYS.
	t.Setenv("PG_QUEUE_ARCHIVE_COMPLETED_AFTER_SECONDS", "3600")
	t.Setenv("PG_QUEUE_DELETE_AFTER_DAYS", "4")
	t.Setenv("PG_QUEUE_RETENTION_DAYS", "6")
	t.Setenv("PG_QUEUE_DELETE_AFTER_HOURS", "0")
	cfg, err = Load()
	if err != nil || cfg.PGQueueDeleteAfterHours != 0 {
		t.Fatalf("PG_QUEUE_DELETE_AFTER_HOURS=0 = %d, err=%v", cfg.PGQueueDeleteAfterHours, err)
	}
}

func TestLoadWorkerHealthConfiguration(t *testing.T) {
	t.Setenv("SERVER_WORKER_HEALTH_PORT", "5052")
	t.Setenv("WORKER_HEALTH_STALE_AFTER", "45s")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.WorkerHealthPort != 5052 || cfg.WorkerHealthStaleAfter != 45*time.Second {
		t.Fatalf("worker health configuration = %d/%s", cfg.WorkerHealthPort, cfg.WorkerHealthStaleAfter)
	}

	t.Setenv("PG_QUEUE_POLL_INTERVAL", "45s")
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "WORKER_HEALTH_STALE_AFTER must be greater than PG_QUEUE_POLL_INTERVAL") {
		t.Fatalf("non-stale worker health configuration error = %v", err)
	}
}

func TestLoadQueueWorkersUsesNativeNameDefaultAndLegacyAliases(t *testing.T) {
	t.Setenv("PG_QUEUE_WORKERS_ENABLE", "")
	t.Setenv("PG_QUEUE_ENABLE_WORKERS", "")
	t.Setenv("QUEUE_WORKERS_ENABLED", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.PGQueueWorkersEnabled {
		t.Fatal("PGQueueWorkersEnabled = false, want native default true")
	}

	t.Setenv("PG_QUEUE_ENABLE_WORKERS", "false")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PGQueueWorkersEnabled {
		t.Fatal("legacy PG_QUEUE_ENABLE_WORKERS=false was ignored")
	}

	t.Setenv("PG_QUEUE_WORKERS_ENABLE", "true")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.PGQueueWorkersEnabled {
		t.Fatal("native variable did not take precedence over legacy alias")
	}

	t.Setenv("PG_QUEUE_WORKERS_ENABLE", "invalid")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted invalid PG_QUEUE_WORKERS_ENABLE")
	}
}

func TestLoadPGQueueConnectionURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgresql://metadata.example/storage")
	t.Setenv("PG_QUEUE_CONNECTION_URL", "postgresql://queue.example/jobs")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseURL != "postgresql://metadata.example/storage" {
		t.Fatalf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.PGQueueConnectionURL != "postgresql://queue.example/jobs" {
		t.Fatalf("PGQueueConnectionURL = %q", cfg.PGQueueConnectionURL)
	}
}

func TestLoadNativeDatabaseResourceDefaultsAndOverrides(t *testing.T) {
	for _, key := range []string{
		"DATABASE_MAX_CONNECTIONS", "PG_QUEUE_MAX_CONNECTIONS",
		"DATABASE_CONNECTION_TIMEOUT", "DATABASE_STATEMENT_TIMEOUT",
	} {
		t.Setenv(key, "")
	}
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseMaxConnections != 20 || cfg.PGQueueMaxConnections != 4 ||
		cfg.DatabaseConnectionTimeout != 3*time.Second || cfg.DatabaseStatementTimeout != 30*time.Second {
		t.Fatalf("database resource defaults = max %d, queue %d, connect %s, statement %s",
			cfg.DatabaseMaxConnections, cfg.PGQueueMaxConnections,
			cfg.DatabaseConnectionTimeout, cfg.DatabaseStatementTimeout)
	}

	t.Setenv("DATABASE_MAX_CONNECTIONS", "31")
	t.Setenv("PG_QUEUE_MAX_CONNECTIONS", "7")
	t.Setenv("DATABASE_CONNECTION_TIMEOUT", "2500")
	t.Setenv("DATABASE_STATEMENT_TIMEOUT", "45000")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DatabaseMaxConnections != 31 || cfg.PGQueueMaxConnections != 7 ||
		cfg.DatabaseConnectionTimeout != 2500*time.Millisecond || cfg.DatabaseStatementTimeout != 45*time.Second {
		t.Fatalf("database resource overrides = max %d, queue %d, connect %s, statement %s",
			cfg.DatabaseMaxConnections, cfg.PGQueueMaxConnections,
			cfg.DatabaseConnectionTimeout, cfg.DatabaseStatementTimeout)
	}

	t.Setenv("DATABASE_CONNECTION_TIMEOUT", "0")
	t.Setenv("DATABASE_STATEMENT_TIMEOUT", "0")
	if cfg, err = Load(); err != nil || cfg.DatabaseConnectionTimeout != 0 || cfg.DatabaseStatementTimeout != 0 {
		t.Fatalf("zero timeout configuration = %#v, %v", cfg, err)
	}
	for _, test := range []struct{ key, value string }{
		{"DATABASE_MAX_CONNECTIONS", "0"},
		{"PG_QUEUE_MAX_CONNECTIONS", "-1"},
		{"DATABASE_CONNECTION_TIMEOUT", "-1"},
		{"DATABASE_STATEMENT_TIMEOUT", "not-a-number"},
	} {
		t.Run(test.key, func(t *testing.T) {
			t.Setenv("DATABASE_MAX_CONNECTIONS", "20")
			t.Setenv("PG_QUEUE_MAX_CONNECTIONS", "4")
			t.Setenv("DATABASE_CONNECTION_TIMEOUT", "3000")
			t.Setenv("DATABASE_STATEMENT_TIMEOUT", "30000")
			t.Setenv(test.key, test.value)
			if _, err := Load(); err == nil {
				t.Fatalf("Load accepted %s=%q", test.key, test.value)
			}
		})
	}
}

func TestLoadParsesTUSExpiryMilliseconds(t *testing.T) {
	t.Setenv("TUS_URL_EXPIRY_MS", "2500")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TUSURLExpiry != 2500*time.Millisecond {
		t.Fatalf("TUSURLExpiry = %s", cfg.TUSURLExpiry)
	}
	t.Setenv("TUS_URL_EXPIRY_MS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted zero TUS_URL_EXPIRY_MS")
	}
}

func TestLoadParsesTUSConcurrencyLimit(t *testing.T) {
	t.Setenv("TUS_MAX_CONCURRENT_UPLOADS", "17")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TUSMaxConcurrentUploads != 17 {
		t.Fatalf("TUSMaxConcurrentUploads = %d", cfg.TUSMaxConcurrentUploads)
	}
	t.Setenv("TUS_MAX_CONCURRENT_UPLOADS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted zero TUS_MAX_CONCURRENT_UPLOADS")
	}
}

func TestLoadParsesSignedUploadExpiration(t *testing.T) {
	t.Setenv("UPLOAD_SIGNED_URL_EXPIRATION_TIME", "17")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.UploadSignedURLExpiration != 17*time.Second {
		t.Fatalf("UploadSignedURLExpiration = %s", cfg.UploadSignedURLExpiration)
	}
	t.Setenv("UPLOAD_SIGNED_URL_EXPIRATION_TIME", "")
	t.Setenv("SIGNED_UPLOAD_URL_EXPIRATION_TIME", "23")
	cfg, err = Load()
	if err != nil || cfg.UploadSignedURLExpiration != 23*time.Second {
		t.Fatalf("legacy signed upload expiration = %s, err=%v", cfg.UploadSignedURLExpiration, err)
	}
	t.Setenv("SIGNED_UPLOAD_URL_EXPIRATION_TIME", "0")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted zero signed upload expiration")
	}
}

func TestLoadURLSigningJWKType(t *testing.T) {
	t.Setenv("AUTH_URL_SIGNING_JWK_TYPE", "")
	cfg, err := Load()
	if err != nil || cfg.URLSigningJWKType != "HS512" {
		t.Fatalf("default URL signing JWK type = %q, err=%v", cfg.URLSigningJWKType, err)
	}
	t.Setenv("AUTH_URL_SIGNING_JWK_TYPE", "es256")
	cfg, err = Load()
	if err != nil || cfg.URLSigningJWKType != "ES256" {
		t.Fatalf("ES256 URL signing JWK type = %q, err=%v", cfg.URLSigningJWKType, err)
	}
	t.Setenv("AUTH_URL_SIGNING_JWK_TYPE", "RS256")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted unsupported AUTH_URL_SIGNING_JWK_TYPE")
	}
}

func TestLoadParsesTUSExternalLocationConfiguration(t *testing.T) {
	t.Setenv("TUS_URL_PATH", "/proxy/storage/resumable/")
	t.Setenv("STORAGE_PUBLIC_URL", "http://storage.example.test:8443/ignored/base")
	t.Setenv("REQUEST_ALLOW_X_FORWARDED_PATH", "true")
	t.Setenv("NODE_ENV", "production")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TUSURLPath != "/proxy/storage/resumable" {
		t.Fatalf("TUSURLPath = %q", cfg.TUSURLPath)
	}
	if cfg.StoragePublicURL != "http://storage.example.test:8443/ignored/base" {
		t.Fatalf("StoragePublicURL = %q", cfg.StoragePublicURL)
	}
	if !cfg.RequestAllowXForwardedPath || !cfg.IsProduction {
		t.Fatalf("forwarded path / production = %v / %v", cfg.RequestAllowXForwardedPath, cfg.IsProduction)
	}
}

func TestLoadUsesNativeTUSURLPathDefault(t *testing.T) {
	t.Setenv("TUS_URL_PATH", "")
	t.Setenv("STORAGE_PUBLIC_URL", "")
	t.Setenv("REQUEST_ALLOW_X_FORWARDED_PATH", "")
	t.Setenv("NODE_ENV", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TUSURLPath != DefaultTUSURLPath {
		t.Fatalf("TUSURLPath = %q, want %q", cfg.TUSURLPath, DefaultTUSURLPath)
	}
	if cfg.RequestAllowXForwardedPath || cfg.IsProduction {
		t.Fatalf("unexpected defaults: forwarded path / production = %v / %v", cfg.RequestAllowXForwardedPath, cfg.IsProduction)
	}
}

func TestLoadRejectsUnsafeTUSExternalLocationConfiguration(t *testing.T) {
	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "network path", key: "TUS_URL_PATH", value: "//attacker.example/upload"},
		{name: "relative path", key: "TUS_URL_PATH", value: "upload/resumable"},
		{name: "dot segment", key: "TUS_URL_PATH", value: "/upload/../resumable"},
		{name: "escaped separator", key: "TUS_URL_PATH", value: "/upload%2fresumable"},
		{name: "header injection", key: "TUS_URL_PATH", value: "/upload/resumable%0d%0aLocation:%20https://attacker.example"},
		{name: "public URL scheme", key: "STORAGE_PUBLIC_URL", value: "javascript://attacker.example"},
		{name: "public URL credentials", key: "STORAGE_PUBLIC_URL", value: "https://user:secret@storage.example.test"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TUS_URL_PATH", DefaultTUSURLPath)
			t.Setenv("STORAGE_PUBLIC_URL", "")
			t.Setenv(test.key, test.value)
			if _, err := Load(); err == nil {
				t.Fatalf("Load accepted %s=%q", test.key, test.value)
			}
		})
	}
}

func TestLoadParsesEmptyBucketMaximum(t *testing.T) {
	t.Setenv("STORAGE_EMPTY_BUCKET_MAX", "0")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StorageEmptyBucketMax != 0 {
		t.Fatalf("StorageEmptyBucketMax = %d, want 0", cfg.StorageEmptyBucketMax)
	}
	t.Setenv("STORAGE_EMPTY_BUCKET_MAX", "-1")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted a negative STORAGE_EMPTY_BUCKET_MAX")
	}
}

func TestLoadParsesImageTransformationLimits(t *testing.T) {
	t.Setenv("IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE", "10")
	t.Setenv("IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE", "4096")
	t.Setenv("IMGPROXY_REQUEST_TIMEOUT", "7")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ImageTransformationLimitMinSize != 10 || cfg.ImageTransformationLimitMaxSize != 4096 {
		t.Fatalf("image limits = %d..%d", cfg.ImageTransformationLimitMinSize, cfg.ImageTransformationLimitMaxSize)
	}
	if cfg.ImgproxyRequestTimeout != 7*time.Second {
		t.Fatalf("imgproxy timeout = %s", cfg.ImgproxyRequestTimeout)
	}
}

func TestLoadParsesVectorLimits(t *testing.T) {
	t.Setenv("VECTOR_MAX_BUCKETS", "7")
	t.Setenv("VECTOR_MAX_INDEXES", "11")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.VectorMaxBuckets != 7 || cfg.VectorMaxIndexes != 11 {
		t.Fatalf("vector limits = %d/%d", cfg.VectorMaxBuckets, cfg.VectorMaxIndexes)
	}
}

func TestLoadRejectsInvertedImageTransformationLimits(t *testing.T) {
	t.Setenv("IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE", "100")
	t.Setenv("IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE", "99")
	if _, err := Load(); err == nil {
		t.Fatal("Load accepted inverted image transformation limits")
	}
}

func TestLoadUsesUpstreamCompatibleAliases(t *testing.T) {
	t.Setenv("PORT", "5100")
	t.Setenv("ADMIN_PORT", "5101")
	t.Setenv("HOST", "127.0.0.1")
	t.Setenv("IS_MULTITENANT", "true")
	t.Setenv("PGRST_JWT_SECRET", "fallback-secret")
	t.Setenv("ENCRYPTION_KEY", "fallback-encryption-key")
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", `^([a-z0-9-]+)\.storage\.local$`)
	t.Setenv("ANON_KEY", "upstream-anon-key")
	t.Setenv("SERVICE_KEY", "upstream-service-key")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got, want := cfg.Address(), "127.0.0.1:5100"; got != want {
		t.Fatalf("Address() = %q, want %q", got, want)
	}
	if got, want := cfg.AdminAddress(), "127.0.0.1:5101"; got != want {
		t.Fatalf("AdminAddress() = %q, want %q", got, want)
	}
	if !cfg.MultiTenant {
		t.Fatal("MultiTenant = false, want true")
	}
	if got, want := cfg.JWTSecret, "fallback-secret"; got != want {
		t.Fatalf("JWTSecret = %q, want %q", got, want)
	}
	if got, want := cfg.EncryptionKey, "fallback-encryption-key"; got != want {
		t.Fatalf("EncryptionKey = %q, want %q", got, want)
	}
	if got, want := cfg.AnonKey, "upstream-anon-key"; got != want {
		t.Fatalf("AnonKey = %q, want %q", got, want)
	}
	if got, want := cfg.ServiceKey, "upstream-service-key"; got != want {
		t.Fatalf("ServiceKey = %q, want %q", got, want)
	}
}

func TestLoadRequiresEncryptionKeyForMultiTenant(t *testing.T) {
	t.Setenv("MULTI_TENANT", "true")
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", `^([a-z0-9-]+)\.storage\.local$`)
	t.Setenv("AUTH_ENCRYPTION_KEY", "")
	t.Setenv("ENCRYPTION_KEY", "")

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want missing encryption key error")
	}
}

func TestLoadRequiresForwardedHostCaptureForMultiTenant(t *testing.T) {
	t.Setenv("MULTI_TENANT", "true")
	t.Setenv("AUTH_ENCRYPTION_KEY", "encryption-key")
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", "")
	t.Setenv("X_FORWARDED_HOST_REGEXP", "")

	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want missing forwarded-host regexp error")
	}
}

func TestLoadAllowsEmptyEncryptionKeyForSingleTenant(t *testing.T) {
	t.Setenv("MULTI_TENANT", "false")
	t.Setenv("AUTH_ENCRYPTION_KEY", "")
	t.Setenv("ENCRYPTION_KEY", "")

	if _, err := Load(); err != nil {
		t.Fatalf("Load() error = %v", err)
	}
}

func TestLoadParsesStaticJWKS(t *testing.T) {
	const jwks = `{"keys":[{"kty":"oct","kid":"static-key","k":"c2VjcmV0"}]}`
	t.Setenv("JWT_JWKS", jwks)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got := string(cfg.TenantJWKS); got != jwks {
		t.Fatalf("TenantJWKS = %q, want %q", got, jwks)
	}
}

func TestLoadLeavesStaticJWKSNilWhenUnset(t *testing.T) {
	t.Setenv("JWT_JWKS", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.TenantJWKS != nil {
		t.Fatalf("TenantJWKS = %s, want nil", cfg.TenantJWKS)
	}
}

func TestLoadRejectsInvalidStaticJWKS(t *testing.T) {
	for name, jwks := range map[string]string{
		"invalid JSON":        `{"keys":[}`,
		"missing keys":        `{}`,
		"keys is null":        `{"keys":null}`,
		"key is not object":   `{"keys":["remote-key"]}`,
		"remote URL document": `https://example.test/.well-known/jwks.json`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("JWT_JWKS", jwks)
			if _, err := Load(); err == nil {
				t.Fatal("Load() error = nil, want invalid JWT_JWKS error")
			}
		})
	}
}

func TestLoadRejectsInvalidBackend(t *testing.T) {
	t.Setenv("STORAGE_BACKEND", "memory")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid backend error")
	}
}

func TestLoadSeparatesS3ProtocolCredentialsFromBackendCredentials(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "backend-access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "backend-secret")
	t.Setenv("S3_PROTOCOL_ACCESS_KEY_ID", "protocol-access")
	t.Setenv("S3_PROTOCOL_ACCESS_KEY_SECRET", "protocol-secret")
	t.Setenv("ANON_KEY", "tenant-anon-key")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.S3ProtocolEnabled {
		t.Fatal("S3ProtocolEnabled = false, want default true")
	}
	if cfg.AWSAccessKeyID != "backend-access" || cfg.AWSSecretAccessKey != "backend-secret" {
		t.Fatalf("backend credentials = (%q, %q)", cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey)
	}
	if cfg.S3ProtocolAccessKeyID != "protocol-access" || cfg.S3ProtocolAccessKeySecret != "protocol-secret" {
		t.Fatalf("protocol credentials = (%q, %q)", cfg.S3ProtocolAccessKeyID, cfg.S3ProtocolAccessKeySecret)
	}
	if cfg.AnonKey != "tenant-anon-key" {
		t.Fatalf("AnonKey = %q", cfg.AnonKey)
	}
}

func TestLoadRejectsPartialObjectStoreCredentials(t *testing.T) {
	for _, test := range []struct {
		name  string
		key   string
		value string
	}{
		{name: "backend access only", key: "AWS_ACCESS_KEY_ID", value: "access"},
		{name: "backend secret only", key: "AWS_SECRET_ACCESS_KEY", value: "secret"},
		{name: "session token only", key: "AWS_SESSION_TOKEN", value: "session"},
		{name: "protocol access only", key: "S3_PROTOCOL_ACCESS_KEY_ID", value: "access"},
		{name: "protocol secret only", key: "S3_PROTOCOL_ACCESS_KEY_SECRET", value: "secret"},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, key := range []string{
				"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
				"S3_PROTOCOL_ACCESS_KEY_ID", "S3_PROTOCOL_ACCESS_KEY_SECRET",
			} {
				t.Setenv(key, "")
			}
			t.Setenv(test.key, test.value)
			if _, err := Load(); err == nil {
				t.Fatalf("Load accepted partial credential %s", test.key)
			}
		})
	}
}

func TestLoadCanDisableS3Protocol(t *testing.T) {
	t.Setenv("S3_PROTOCOL_ENABLED", "false")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.S3ProtocolEnabled {
		t.Fatal("S3ProtocolEnabled = true, want false")
	}
}

func TestLoadParsesNativeUploadLimitAliases(t *testing.T) {
	t.Setenv("FILE_SIZE_LIMIT", "123456")
	t.Setenv("FILE_SIZE_LIMIT_STANDARD_UPLOAD", "65432")
	t.Setenv("REQUEST_HARD_LIMITS_ENABLED", "true")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.UploadFileSizeLimit != 123456 || cfg.UploadFileSizeLimitStandard != 65432 || !cfg.RequestHardLimitsEnabled {
		t.Fatalf("unexpected upload limits: global=%d standard=%d hard=%v", cfg.UploadFileSizeLimit, cfg.UploadFileSizeLimitStandard, cfg.RequestHardLimitsEnabled)
	}
}

func TestLoadUsesNativeComposeUploadLimitDefaults(t *testing.T) {
	t.Setenv("UPLOAD_FILE_SIZE_LIMIT", "")
	t.Setenv("FILE_SIZE_LIMIT", "")
	t.Setenv("UPLOAD_FILE_SIZE_LIMIT_STANDARD", "")
	t.Setenv("FILE_SIZE_LIMIT_STANDARD_UPLOAD", "")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.UploadFileSizeLimit != DefaultUploadFileSizeLimit || cfg.UploadFileSizeLimitStandard != DefaultStandardUploadFileSizeLimit {
		t.Fatalf("unexpected defaults: global=%d standard=%d", cfg.UploadFileSizeLimit, cfg.UploadFileSizeLimitStandard)
	}
}

func TestLoadCanRedactAdminTenantSecrets(t *testing.T) {
	t.Setenv("ADMIN_RETURN_TENANT_SENSITIVE_DATA", "false")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AdminReturnSensitiveData {
		t.Fatal("AdminReturnSensitiveData = true, want false")
	}
}

func TestLoadRejectsInvalidUploadLimits(t *testing.T) {
	t.Run("global must be positive", func(t *testing.T) {
		t.Setenv("UPLOAD_FILE_SIZE_LIMIT", "0")
		if _, err := Load(); err == nil {
			t.Fatal("Load() accepted a zero global upload limit")
		}
	})
	t.Run("standard may be disabled but not negative", func(t *testing.T) {
		t.Setenv("UPLOAD_FILE_SIZE_LIMIT_STANDARD", "-1")
		if _, err := Load(); err == nil {
			t.Fatal("Load() accepted a negative standard upload limit")
		}
	})
}

func TestLoadRejectsInvalidPort(t *testing.T) {
	t.Setenv("SERVER_PORT", "70000")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid port error")
	}
}

func TestLoadParsesForwardedHostTenantCapture(t *testing.T) {
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", "^([a-z0-9-]+)\\.storage\\.local$")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.RequestXForwardedHostRegexp == nil {
		t.Fatal("RequestXForwardedHostRegexp = nil")
	}
	match := cfg.RequestXForwardedHostRegexp.FindStringSubmatch("tenant-a.storage.local")
	if len(match) != 2 || match[1] != "tenant-a" {
		t.Fatalf("tenant capture = %#v", match)
	}
}

func TestLoadRejectsForwardedHostPatternWithoutTenantCapture(t *testing.T) {
	t.Setenv("REQUEST_X_FORWARDED_HOST_REGEXP", "^storage\\.local$")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want missing capture error")
	}
}

func TestLoadParsesMigrationStrategy(t *testing.T) {
	t.Setenv("DB_MIGRATIONS_STRATEGY", "progressive")
	t.Setenv("DB_MIGRATIONS_BATCH_SIZE", "17")
	t.Setenv("DB_MIGRATIONS_POLL_INTERVAL", "250ms")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DBMigrationStrategy != "progressive" || cfg.DBMigrationBatchSize != 17 || cfg.DBMigrationPollInterval.String() != "250ms" {
		t.Fatalf("unexpected migration config: %#v", cfg)
	}
}

func TestLoadRejectsInvalidMigrationStrategy(t *testing.T) {
	t.Setenv("DB_MIGRATIONS_STRATEGY", "all-at-once")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid migration strategy error")
	}
}

func TestLoadParsesIcebergRemoteCredentialOptions(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "temporary-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "temporary-secret-key")
	t.Setenv("AWS_SESSION_TOKEN", "temporary-session-token")
	t.Setenv("ICEBERG_CATALOG_PATH_MODE", IcebergCatalogPathModeGlue)
	t.Setenv("ICEBERG_CATALOG_SIGV4_SERVICE", "glue")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got, want := cfg.AWSSessionToken, "temporary-session-token"; got != want {
		t.Fatalf("AWSSessionToken = %q, want %q", got, want)
	}
	if got, want := cfg.IcebergCatalogPathMode, IcebergCatalogPathModeGlue; got != want {
		t.Fatalf("IcebergCatalogPathMode = %q, want %q", got, want)
	}
	if got, want := cfg.IcebergCatalogSigV4Service, "glue"; got != want {
		t.Fatalf("IcebergCatalogSigV4Service = %q, want %q", got, want)
	}
}

func TestLoadRejectsInvalidIcebergCatalogPathMode(t *testing.T) {
	t.Setenv("ICEBERG_CATALOG_PATH_MODE", "auto-retry")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid Iceberg catalog path mode error")
	}
}

func TestLoadRejectsInvalidIcebergCatalogSigV4Service(t *testing.T) {
	t.Setenv("ICEBERG_CATALOG_SIGV4_SERVICE", "glue/service")
	if _, err := Load(); err == nil {
		t.Fatal("Load() error = nil, want invalid Iceberg SigV4 service error")
	}
}

func TestLoadUsesIcebergBucketDetectionDefaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got, want := cfg.IcebergBucketDetectionSuffix, DefaultIcebergBucketDetectionSuffix; got != want {
		t.Fatalf("IcebergBucketDetectionSuffix = %q, want %q", got, want)
	}
	if got, want := cfg.IcebergBucketDetectionMode, IcebergBucketDetectionModeBucket; got != want {
		t.Fatalf("IcebergBucketDetectionMode = %q, want %q", got, want)
	}
}

func TestLoadParsesIcebergBucketDetectionMode(t *testing.T) {
	t.Setenv("ICEBERG_BUCKET_DETECTION_SUFFIX", "--warehouse")
	t.Setenv("ICEBERG_BUCKET_DETECTION_MODE", "full_path")
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if got, want := cfg.IcebergBucketDetectionSuffix, "--warehouse"; got != want {
		t.Fatalf("IcebergBucketDetectionSuffix = %q, want %q", got, want)
	}
	if got, want := cfg.IcebergBucketDetectionMode, IcebergBucketDetectionModeFullPath; got != want {
		t.Fatalf("IcebergBucketDetectionMode = %q, want %q", got, want)
	}
}

func TestLoadRejectsInvalidIcebergBucketDetection(t *testing.T) {
	t.Run("empty suffix", func(t *testing.T) {
		t.Setenv("ICEBERG_BUCKET_DETECTION_SUFFIX", "  ")
		if _, err := Load(); err == nil {
			t.Fatal("Load() error = nil, want empty suffix error")
		}
	})

	t.Run("invalid mode", func(t *testing.T) {
		t.Setenv("ICEBERG_BUCKET_DETECTION_MODE", "PREFIX")
		if _, err := Load(); err == nil {
			t.Fatal("Load() error = nil, want invalid detection mode error")
		}
	})
}

func TestLoadAcceptsNativeStorageBackendAliases(t *testing.T) {
	for _, name := range []string{
		"STORAGE_FILE_ROOT", "FILE_STORAGE_ROOT", "STORAGE_S3_BUCKET", "STORAGE_S3_ENDPOINT",
		"STORAGE_S3_REGION", "STORAGE_S3_FORCE_PATH_STYLE",
	} {
		t.Setenv(name, "")
	}
	t.Setenv("STORAGE_FILE_BACKEND_PATH", "/native/storage")
	t.Setenv("GLOBAL_S3_BUCKET", "native-bucket")
	t.Setenv("GLOBAL_S3_ENDPOINT", "http://native-s3:9000")
	t.Setenv("GLOBAL_S3_FORCE_PATH_STYLE", "true")
	t.Setenv("REGION", "eu-west-2")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StorageFileRoot != "/native/storage" || cfg.StorageS3Bucket != "native-bucket" || cfg.StorageS3Endpoint != "http://native-s3:9000" || !cfg.StorageS3ForcePath || cfg.StorageS3Region != "eu-west-2" {
		t.Fatalf("native aliases not applied: %#v", cfg)
	}
}
