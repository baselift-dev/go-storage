// Package controlplane provides the native multitenant control-database model.
// Sensitive values use the same OpenSSL/CryptoJS envelope as upstream Storage.
package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

const URLSigningKind = "storage-url-signing-key"

var supportedAutomaticGoUpgradeSources = map[string]struct{}{
	"go-storage-bootstrap-v10": {},
}

// tenantBootstrapPolicy turns a live, single-snapshot inspection into a
// one-use policy for the same tenant database. Automatic fleet/on-request
// upgrades are limited to explicitly supported Go migration edges and still
// require the release-level recovery-point reference and acknowledgement that
// rolling an old binary back over the new schema is unsafe. Native and unknown
// schemas remain categorically ineligible, even if their fingerprint is known.
func tenantBootstrapPolicy(source database.MigrationSource, cfg config.Config) (database.BootstrapPolicy, error) {
	switch source.Kind {
	case database.MigrationSourceEmpty:
		return database.BootstrapPolicy{}, nil
	case database.MigrationSourceNative:
		return database.BootstrapPolicy{}, fmt.Errorf("%w: in-place migration of a native Supabase Storage tenant database is disabled", database.ErrUnsafeMigrationSource)
	case database.MigrationSourceUnknown:
		return database.BootstrapPolicy{}, fmt.Errorf("%w: refusing to modify an unowned tenant storage schema", database.ErrUnsafeMigrationSource)
	case database.MigrationSourceGo:
		if !source.GoOwnershipProven {
			return database.BootstrapPolicy{}, fmt.Errorf("%w: Go tenant marker is not backed by an ownership audit", database.ErrUnsafeMigrationSource)
		}
		if source.GoVersion == database.CurrentBootstrapVersion && source.GoStatus == "COMPLETED" {
			return database.BootstrapPolicy{}, nil
		}
		_, supportedPrevious := supportedAutomaticGoUpgradeSources[source.GoVersion]
		resumableCurrent := source.GoPendingTarget == database.CurrentBootstrapVersion &&
			(source.GoPendingStatus == "RUNNING" || source.GoPendingStatus == "FAILED")
		if (!supportedPrevious || source.GoStatus != "COMPLETED") && !resumableCurrent {
			return database.BootstrapPolicy{}, fmt.Errorf("%w: unsupported automatic Go tenant migration from version %q with status %q", database.ErrUnsafeMigrationSource, source.GoVersion, source.GoStatus)
		}
		if strings.TrimSpace(cfg.DBMigrationBackupReference) == "" {
			return database.BootstrapPolicy{}, fmt.Errorf("%w: DB_MIGRATION_BACKUP_REFERENCE is required for automatic tenant upgrades", database.ErrUnsafeMigrationSource)
		}
		if !cfg.DBMigrationAcknowledgeNoRollback {
			return database.BootstrapPolicy{}, fmt.Errorf("%w: DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK=true is required for automatic tenant upgrades", database.ErrUnsafeMigrationSource)
		}
		return database.BootstrapPolicy{
			ExpectedSourceFingerprint:   source.Fingerprint,
			BackupReference:             cfg.DBMigrationBackupReference,
			AcknowledgeNoBinaryRollback: true,
			RequireExactSource:          true,
		}, nil
	default:
		return database.BootstrapPolicy{}, fmt.Errorf("%w: unsupported tenant migration source %q", database.ErrUnsafeMigrationSource, source.Kind)
	}
}

// TenantBootstrapOptions carries tenant feature state that is intentionally
// stored in the control database, not in the tenant database being migrated.
type TenantBootstrapOptions struct {
	TenantID      string
	VectorEnabled bool
}

// LoadTenantBootstrapOptions reads only control-plane feature state needed to
// decide whether a migrations-disabled process must verify pgvector readiness.
// DDL itself remains controlled exclusively by
// VECTOR_STORE_MIGRATIONS_ENABLED.
func LoadTenantBootstrapOptions(ctx context.Context, controlDB *database.Pool, encryptionKey, tenantID string) (TenantBootstrapOptions, error) {
	tenant, err := LoadTenant(ctx, controlDB, encryptionKey, tenantID)
	if err != nil {
		return TenantBootstrapOptions{}, err
	}
	return TenantBootstrapOptions{TenantID: tenantID, VectorEnabled: tenant.FeatureVectorBuckets}, nil
}

// BootstrapTenantDatabase is the only automatic tenant bootstrap entrypoint.
// BootstrapWithPolicy re-inspects under the database lifecycle lock, so a
// source that changes after this preflight fails the exact fingerprint gate.
// For pgvector tenants, the same lifecycle also provisions/verifies the
// physical vector schema before the caller may publish COMPLETED.
func BootstrapTenantDatabase(ctx context.Context, tenantDB *database.Pool, cfg config.Config, featureOptions ...TenantBootstrapOptions) error {
	if tenantDB == nil {
		return fmt.Errorf("tenant database is not configured")
	}
	source, err := tenantDB.InspectMigrationSource(ctx)
	if err != nil {
		return err
	}
	policy, err := tenantBootstrapPolicy(source, cfg)
	if err != nil {
		return err
	}
	if err := tenantDB.BootstrapWithPolicy(ctx, policy); err != nil {
		return err
	}
	var features TenantBootstrapOptions
	if len(featureOptions) > 0 {
		features = featureOptions[0]
	}
	if cfg.VectorBucketProvider != string(vector.BackendPGVector) {
		return nil
	}
	// Native runs the vector-store migrations for every pgvector tenant when
	// enabled, independently of the tenant feature flag. With migrations
	// disabled, a vector-enabled tenant is verified read-only and COMPLETED is
	// withheld until an operator has provisioned the physical schema.
	if !cfg.VectorStoreMigrationsEnabled && !features.VectorEnabled {
		return nil
	}
	if strings.TrimSpace(features.TenantID) == "" {
		return errors.New("tenant ID is required to migrate the pgvector physical schema")
	}
	migrator := vector.NewWithOptions(tenantDB, vector.Options{
		Backend:         vector.BackendPGVector,
		TenantID:        features.TenantID,
		StoreMigrations: cfg.VectorStoreMigrationsEnabled,
		VectorDB:        tenantDB,
		CoordinationDB:  tenantDB,
		MultiTenant:     true,
	})
	if err := migrator.Ready(ctx); err != nil {
		return fmt.Errorf("migrate tenant pgvector physical schema: %w", err)
	}
	return nil
}

// Tenant is the decrypted form of one native public.tenants row.
type Tenant struct {
	ID                               string
	AnonKey                          string
	DatabaseURL                      string
	DatabasePoolURL                  *string
	JWTSecret                        string
	ServiceKey                       string
	JWKS                             json.RawMessage
	FileSizeLimit                    int64
	DeleteObjectsLimit               *int
	MaxConnections                   *int
	FeatureImageTransformation       bool
	ImageTransformationMaxResolution *int
	FeaturePurgeCache                bool
	FeatureS3Protocol                bool
	FeatureIcebergCatalog            bool
	IcebergMaxNamespaces             int
	IcebergMaxTables                 int
	IcebergMaxCatalogs               int
	FeatureVectorBuckets             bool
	VectorMaxBuckets                 int
	VectorMaxIndexes                 int
	MigrationsVersion                *string
	MigrationsStatus                 *string
	TracingMode                      string
	DisableEvents                    []string
	DatabasePoolMode                 *string
	CreatedAt                        time.Time
	CursorID                         int
}

// LoadTenant reads and decrypts one native tenant record.
func LoadTenant(ctx context.Context, db *database.Pool, encryptionKey, tenantID string) (Tenant, error) {
	if db == nil || strings.TrimSpace(tenantID) == "" {
		return Tenant{}, fmt.Errorf("tenant control database and id are required")
	}
	var tenant Tenant
	var encryptedAnon, encryptedDatabase, encryptedJWT, encryptedService string
	var encryptedPool *string
	err := db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, tenantSelect+" where id=$1", tenantID).Scan(
			&tenant.ID, &encryptedAnon, &encryptedDatabase, &encryptedPool,
			&tenant.MaxConnections, &encryptedJWT, &tenant.JWKS, &encryptedService,
			&tenant.FileSizeLimit, &tenant.DeleteObjectsLimit, &tenant.FeatureS3Protocol,
			&tenant.FeaturePurgeCache, &tenant.FeatureImageTransformation,
			&tenant.ImageTransformationMaxResolution, &tenant.FeatureIcebergCatalog,
			&tenant.IcebergMaxNamespaces, &tenant.IcebergMaxTables, &tenant.IcebergMaxCatalogs,
			&tenant.FeatureVectorBuckets, &tenant.VectorMaxBuckets, &tenant.VectorMaxIndexes,
			&tenant.MigrationsVersion, &tenant.MigrationsStatus, &tenant.TracingMode,
			&tenant.DisableEvents, &tenant.DatabasePoolMode, &tenant.CreatedAt, &tenant.CursorID,
		)
	})
	if err != nil {
		return Tenant{}, err
	}
	if tenant.AnonKey, err = decryptField(encryptedAnon, encryptionKey, "anon_key"); err != nil {
		return Tenant{}, err
	}
	if tenant.DatabaseURL, err = decryptField(encryptedDatabase, encryptionKey, "database_url"); err != nil {
		return Tenant{}, err
	}
	if tenant.JWTSecret, err = decryptField(encryptedJWT, encryptionKey, "jwt_secret"); err != nil {
		return Tenant{}, err
	}
	if tenant.ServiceKey, err = decryptField(encryptedService, encryptionKey, "service_key"); err != nil {
		return Tenant{}, err
	}
	if encryptedPool != nil {
		value, decryptErr := decryptField(*encryptedPool, encryptionKey, "database_pool_url")
		if decryptErr != nil {
			return Tenant{}, decryptErr
		}
		tenant.DatabasePoolURL = &value
	}
	return tenant, nil
}

const tenantSelect = `select
  id,anon_key,database_url,database_pool_url,max_connections,jwt_secret,jwks,
  service_key,file_size_limit,delete_objects_limit,feature_s3_protocol,
  feature_purge_cache,feature_image_transformation,image_transformation_max_resolution,
  feature_iceberg_catalog,feature_iceberg_catalog_max_namespaces,
  feature_iceberg_catalog_max_tables,feature_iceberg_catalog_max_catalogs,
  feature_vector_buckets,feature_vector_buckets_max_buckets,
  feature_vector_buckets_max_indexes,migrations_version,migrations_status,
  tracing_mode,disable_events,database_pool_mode,created_at,cursor_id
from public.tenants`

func decryptField(value, key, name string) (string, error) {
	decrypted, err := auth.DecryptOpenSSL(value, key)
	if err != nil {
		return "", fmt.Errorf("decrypt tenant %s: %w", name, err)
	}
	return decrypted, nil
}

// LoadDatabaseURL is the narrow control-plane lookup used by migration and
// Iceberg workers. It never falls back to the control database URL.
func LoadDatabaseURL(ctx context.Context, db *database.Pool, encryptionKey, tenantID string) (string, error) {
	var encrypted string
	err := db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "select database_url from public.tenants where id=$1", tenantID).Scan(&encrypted)
	})
	if err != nil {
		return "", err
	}
	value, err := decryptField(encrypted, encryptionKey, "database_url")
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(value) == "" {
		return "", fmt.Errorf("tenant database is not configured")
	}
	return value, nil
}

// DatabaseTargets separates the direct connection used for DDL from the
// optional pooler connection used by request traffic. They must resolve to the
// same bootstrapped database; a control-plane COMPLETED value is not by itself
// sufficient proof because two databases can carry the same schema version.
type DatabaseTargets struct {
	MigrationURL string
	RuntimeURL   string
}

func LoadDatabaseTargets(ctx context.Context, db *database.Pool, encryptionKey, tenantID string) (DatabaseTargets, error) {
	var encryptedDatabase string
	var encryptedPool *string
	err := db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select database_url,database_pool_url from public.tenants where id=$1`, tenantID).
			Scan(&encryptedDatabase, &encryptedPool)
	})
	if err != nil {
		return DatabaseTargets{}, err
	}
	direct, err := decryptField(encryptedDatabase, encryptionKey, "database_url")
	if err != nil {
		return DatabaseTargets{}, err
	}
	if strings.TrimSpace(direct) == "" {
		return DatabaseTargets{}, fmt.Errorf("tenant database is not configured")
	}
	targets := DatabaseTargets{MigrationURL: direct, RuntimeURL: direct}
	if encryptedPool != nil {
		poolURL, decryptErr := decryptField(*encryptedPool, encryptionKey, "database_pool_url")
		if decryptErr != nil {
			return DatabaseTargets{}, decryptErr
		}
		if strings.TrimSpace(poolURL) == "" {
			return DatabaseTargets{}, fmt.Errorf("tenant database pool is not configured")
		}
		targets.RuntimeURL = poolURL
	}
	return targets, nil
}

// VerifySameStorageDatabase proves that the direct migration connection and
// runtime pool connection see the same stable Go-owned database identity.
func VerifySameStorageDatabase(ctx context.Context, migrationDB, runtimeDB *database.Pool) error {
	if migrationDB == nil || runtimeDB == nil {
		return fmt.Errorf("tenant database target is not configured")
	}
	if err := migrationDB.RequireCurrentBootstrap(ctx); err != nil {
		return fmt.Errorf("tenant migration database is not current: %w", err)
	}
	if err := runtimeDB.RequireCurrentBootstrap(ctx); err != nil {
		return fmt.Errorf("tenant runtime database is not current: %w", err)
	}
	return database.VerifySameStorageDatabaseTarget(ctx, migrationDB, runtimeDB)
}

// RuntimeConfig applies the native per-tenant values and merges the legacy
// public.tenants.jwks object with active encrypted public.tenants_jwks rows.
func (tenant Tenant) RuntimeConfig(ctx context.Context, db *database.Pool, base config.Config) (config.Config, error) {
	cfg := base
	cfg.TenantID = tenant.ID
	cfg.AnonKey = tenant.AnonKey
	cfg.DatabaseURL = tenant.DatabaseURL
	if tenant.DatabasePoolURL != nil && strings.TrimSpace(*tenant.DatabasePoolURL) != "" {
		cfg.DatabaseURL = *tenant.DatabasePoolURL
	}
	cfg.JWTSecret = tenant.JWTSecret
	cfg.TenantFileSizeLimit = &tenant.FileSizeLimit
	cfg.TenantDeleteObjectsLimit = tenant.DeleteObjectsLimit
	cfg.TenantDisableEvents = append([]string{}, tenant.DisableEvents...)
	cfg.S3ProtocolEnabled = cfg.S3ProtocolEnabled && tenant.FeatureS3Protocol
	// Native only registers render routes when the process-level feature is
	// enabled, then applies the tenant feature gate in multitenant mode. A
	// tenant flag must therefore never turn on a globally disabled renderer.
	cfg.ImageTransformationEnabled = base.ImageTransformationEnabled && tenant.FeatureImageTransformation
	cfg.ImageTransformationMaxResolution = tenant.ImageTransformationMaxResolution
	cfg.IcebergEnabled = cfg.IcebergEnabled || tenant.FeatureIcebergCatalog
	cfg.IcebergMaxCatalogs = tenant.IcebergMaxCatalogs
	cfg.IcebergMaxNamespaces = tenant.IcebergMaxNamespaces
	cfg.IcebergMaxTables = tenant.IcebergMaxTables
	cfg.VectorEnabled = cfg.VectorEnabled || tenant.FeatureVectorBuckets
	cfg.VectorMaxBuckets = tenant.VectorMaxBuckets
	cfg.VectorMaxIndexes = tenant.VectorMaxIndexes
	merged, err := LoadMergedJWKS(ctx, db, cfg.EncryptionKey, tenant.ID, tenant.JWKS)
	if err != nil {
		return config.Config{}, err
	}
	cfg.TenantJWKS = merged
	return cfg, nil
}

// LoadDisabledEvents is the narrow worker lookup for webhook suppression. It
// intentionally avoids decrypting unrelated tenant credentials on every job.
func LoadDisabledEvents(ctx context.Context, db *database.Pool, tenantID string) ([]string, error) {
	if db == nil || strings.TrimSpace(tenantID) == "" {
		return nil, fmt.Errorf("tenant control database and id are required")
	}
	values := []string{}
	err := db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select coalesce(disable_events,'{}'::text[]) from public.tenants where id=$1`, tenantID).Scan(&values)
	})
	if values == nil {
		values = []string{}
	}
	return values, err
}

// LoadMergedJWKS returns a verifier-compatible JWKS. Dynamic JWK identifiers
// are synthesized exactly as native Storage does: <kind>_<uuid>.
func LoadMergedJWKS(ctx context.Context, db *database.Pool, encryptionKey, tenantID string, legacy json.RawMessage) (json.RawMessage, error) {
	keys := make([]json.RawMessage, 0)
	if len(strings.TrimSpace(string(legacy))) != 0 && string(legacy) != "null" {
		var set struct {
			Keys []json.RawMessage `json:"keys"`
		}
		if err := json.Unmarshal(legacy, &set); err != nil {
			return nil, fmt.Errorf("decode tenant jwks: %w", err)
		}
		keys = append(keys, set.Keys...)
	}
	err := db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
select id::text,kind,content
from public.tenants_jwks
where tenant_id=$1 and active=true
order by created_at,id`, tenantID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, kind, encrypted string
			if err := rows.Scan(&id, &kind, &encrypted); err != nil {
				return err
			}
			plaintext, err := auth.DecryptOpenSSL(encrypted, encryptionKey)
			if err != nil {
				return fmt.Errorf("decrypt tenant JWK %s_%s: %w", kind, id, err)
			}
			var jwk map[string]any
			if err := json.Unmarshal([]byte(plaintext), &jwk); err != nil {
				return fmt.Errorf("decode tenant JWK %s_%s: %w", kind, id, err)
			}
			if len(jwk) == 0 {
				return fmt.Errorf("tenant JWK %s_%s is empty", kind, id)
			}
			jwk["kid"] = PublicJWKID(kind, id)
			encoded, err := json.Marshal(jwk)
			if err != nil {
				return err
			}
			keys = append(keys, encoded)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(struct {
		Keys []json.RawMessage `json:"keys"`
	}{Keys: keys})
	return encoded, err
}

func PublicJWKID(kind, id string) string { return kind + "_" + id }

// JWKUUID extracts the native UUID suffix without interpreting underscores in
// kind. Only UUID-backed native identifiers are accepted.
func JWKUUID(kid string) (uuid.UUID, error) {
	separator := strings.LastIndexByte(kid, '_')
	if separator < 1 || separator == len(kid)-1 {
		return uuid.Nil, fmt.Errorf("invalid JWK kid")
	}
	id, err := uuid.Parse(kid[separator+1:])
	if err != nil {
		return uuid.Nil, fmt.Errorf("invalid JWK kid: %w", err)
	}
	return id, nil
}

// ValidatePublicJWK accepts the public JWK families supported by the native
// jose verifier. Symmetric oct keys are also retained for URL signing.
func ValidatePublicJWK(jwk map[string]any) error {
	stringValue := func(name string) string {
		value, _ := jwk[name].(string)
		return strings.TrimSpace(value)
	}
	switch stringValue("kty") {
	case "oct":
		if stringValue("k") == "" {
			return errors.New("oct JWK requires k")
		}
	case "RSA":
		for _, private := range []string{"d", "p", "q", "dp", "dq", "qi", "oth"} {
			if _, exists := jwk[private]; exists {
				return errors.New("RSA private JWK material is not accepted")
			}
		}
		if stringValue("n") == "" || stringValue("e") == "" {
			return errors.New("RSA JWK requires n and e")
		}
	case "EC":
		if _, exists := jwk["d"]; exists {
			return errors.New("EC private JWK material is not accepted")
		}
		if stringValue("crv") == "" || stringValue("x") == "" || stringValue("y") == "" {
			return errors.New("EC JWK requires crv, x and y")
		}
	case "OKP":
		if _, exists := jwk["d"]; exists {
			return errors.New("OKP private JWK material is not accepted")
		}
		if stringValue("crv") == "" || stringValue("x") == "" {
			return errors.New("OKP JWK requires crv and x")
		}
	default:
		return errors.New("unsupported JWK kty")
	}
	return nil
}
