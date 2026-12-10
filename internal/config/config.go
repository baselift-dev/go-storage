package config

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	defaultHost             = "0.0.0.0"
	defaultPort             = 5000
	defaultAdminPort        = 5001
	defaultWorkerHealthPort = 5002
	defaultVersion          = "0.0.0"

	IcebergCatalogPathModeWarehouse            = "warehouse"
	IcebergCatalogPathModeStandard             = "standard"
	IcebergCatalogPathModeGlue                 = "glue"
	DefaultIcebergCatalogSigV4Service          = "s3tables"
	IcebergBucketDetectionModeBucket           = "BUCKET"
	IcebergBucketDetectionModeFullPath         = "FULL_PATH"
	DefaultIcebergBucketDetectionSuffix        = "--table-s3"
	DefaultUploadFileSizeLimit                 = int64(500 << 20)
	DefaultDatabaseMaxConnections              = 20
	DefaultPGQueueMaxConnections               = 4
	DefaultPGQueueArchiveCompletedAfterSeconds = 7200
	DefaultPGQueueDeleteAfterDays              = 2
	DefaultPGQueueRetentionDays                = 2
	DefaultDatabaseConnectionTimeout           = 3 * time.Second
	DefaultDatabaseStatementTimeout            = 30 * time.Second
	DefaultTUSURLPath                          = "/upload/resumable"
	// Native Storage treats zero as "no additional standard-upload ceiling";
	// the global/tenant/bucket limits still apply.
	DefaultStandardUploadFileSizeLimit = int64(0)
)

// Config contains the initial compatibility subset of Storage's environment
// contract. New fields are added only with a corresponding upstream contract
// test so defaults and aliases do not drift silently.
type Config struct {
	Host                        string
	Port                        int
	AdminPort                   int
	Version                     string
	MultiTenant                 bool
	RequestXForwardedHostRegexp *regexp.Regexp
	DatabaseURL                 string
	DatabaseMaxConnections      int
	DatabaseConnectionTimeout   time.Duration
	DatabaseStatementTimeout    time.Duration
	StorageBackend              string
	StorageFileRoot             string
	StorageS3Bucket             string
	StorageS3Endpoint           string
	StorageS3Region             string
	StorageS3ForcePath          bool
	AWSAccessKeyID              string
	AWSSecretAccessKey          string
	AWSSessionToken             string
	S3ProtocolEnabled           bool
	S3ProtocolAccessKeyID       string
	S3ProtocolAccessKeySecret   string
	// S3ProtocolNonCanonicalHostHeader names a request header that carries the host the S3
	// client addressed when a proxy in front of this service replaces the Host header.
	S3ProtocolNonCanonicalHostHeader    string
	AnonKey                             string
	ServiceKey                          string
	JWTSecret                           string
	JWTAlgorithm                        string
	EncryptionKey                       string
	TenantJWKS                          json.RawMessage
	URLSigningJWKType                   string
	TenantFileSizeLimit                 *int64
	TenantDeleteObjectsLimit            *int
	TenantDisableEvents                 []string
	StorageEmptyBucketMax               int
	UploadFileSizeLimit                 int64
	UploadFileSizeLimitStandard         int64
	UploadSignedURLExpiration           time.Duration
	RequestHardLimitsEnabled            bool
	TenantID                            string
	TUSUseFileVersionSeparator          bool
	TUSURLPath                          string
	TUSURLExpiry                        time.Duration
	TUSMaxConcurrentUploads             int
	StoragePublicURL                    string
	RequestAllowXForwardedPath          bool
	IsProduction                        bool
	PrometheusMetricsEnabled            bool
	CDNPurgeEndpointURL                 string
	CDNPurgeEndpointKey                 string
	VectorEnabled                       bool
	VectorBucketProvider                string
	VectorS3Buckets                     []string
	VectorBucketRegion                  string
	VectorBucketEndpoint                string
	VectorDatabaseURL                   string
	VectorDatabaseCreate                bool
	VectorStoreMigrationsEnabled        bool
	VectorMaxBuckets                    int
	VectorMaxIndexes                    int
	IcebergEnabled                      bool
	IcebergWarehouse                    string
	IcebergShards                       []string
	IcebergCatalogURL                   string
	IcebergCatalogAuthType              string
	IcebergCatalogToken                 string
	IcebergCatalogPathMode              string
	IcebergCatalogSigV4Service          string
	IcebergMaxCatalogs                  int
	IcebergMaxNamespaces                int
	IcebergMaxTables                    int
	IcebergS3DeleteEnabled              bool
	IcebergBucketDetectionSuffix        string
	IcebergBucketDetectionMode          string
	AdminAPIKeys                        []string
	AdminReturnSensitiveData            bool
	ImageTransformationEnabled          bool
	ImageTransformationLimitMinSize     int
	ImageTransformationLimitMaxSize     int
	ImageTransformationMaxResolution    *int
	ImgproxyURL                         string
	ImgproxyRequestTimeout              time.Duration
	RenderSourceURL                     string
	PGQueueEnabled                      bool
	PGQueueConnectionURL                string
	PGQueueMaxConnections               int
	PGQueueWorkersEnabled               bool
	PGQueuePollInterval                 time.Duration
	PGQueueRetryLimit                   int
	PGQueueArchiveCompletedAfterSeconds int
	PGQueueDeleteAfterDays              int
	PGQueueDeleteAfterHours             int
	PGQueueRetentionDays                int
	PGQueueTenantBatchSize              int
	PGQueueTenantJobLimit               int
	PGQueueTenantConcurrency            int
	PGQueueTenantConnectTimeout         time.Duration
	WorkerHealthPort                    int
	WorkerHealthStaleAfter              time.Duration
	DBBootstrapOnStartup                bool
	DBBootstrapRepair                   bool
	DBMigrationSourceFingerprint        string
	DBMigrationBackupReference          string
	DBMigrationAcknowledgeNoRollback    bool
	DBMigrationStrategy                 string
	DBMigrationBatchSize                int
	DBMigrationPollInterval             time.Duration
	WebhookURL                          string
	WebhookAPIKey                       string
}

func Load() (Config, error) {
	port, err := envPort("SERVER_PORT", "PORT", defaultPort)
	if err != nil {
		return Config{}, err
	}
	adminPort, err := envPort("SERVER_ADMIN_PORT", "ADMIN_PORT", defaultAdminPort)
	if err != nil {
		return Config{}, err
	}
	workerHealthPort, err := envPort("SERVER_WORKER_HEALTH_PORT", "", defaultWorkerHealthPort)
	if err != nil {
		return Config{}, err
	}
	multiTenant, err := envBool("MULTI_TENANT", "IS_MULTITENANT", false)
	if err != nil {
		return Config{}, err
	}
	forwardedHostPattern := envString("REQUEST_X_FORWARDED_HOST_REGEXP", "X_FORWARDED_HOST_REGEXP", "")
	var forwardedHostRegexp *regexp.Regexp
	if forwardedHostPattern != "" {
		forwardedHostRegexp, err = regexp.Compile(forwardedHostPattern)
		if err != nil {
			return Config{}, fmt.Errorf("REQUEST_X_FORWARDED_HOST_REGEXP: %w", err)
		}
		if forwardedHostRegexp.NumSubexp() < 1 {
			return Config{}, fmt.Errorf("REQUEST_X_FORWARDED_HOST_REGEXP must capture the tenant id")
		}
	}
	forcePathStyle, err := envBoolAliases("STORAGE_S3_FORCE_PATH_STYLE", []string{"GLOBAL_S3_FORCE_PATH_STYLE"}, false)
	if err != nil {
		return Config{}, err
	}
	s3ProtocolEnabled, err := envBool("S3_PROTOCOL_ENABLED", "", true)
	if err != nil {
		return Config{}, err
	}
	fileVersionSeparator, err := envBool("TUS_USE_FILE_VERSION_SEPARATOR", "", false)
	if err != nil {
		return Config{}, err
	}
	tusURLPath, err := NormalizeTUSURLPath(envString("TUS_URL_PATH", "", DefaultTUSURLPath))
	if err != nil {
		return Config{}, fmt.Errorf("TUS_URL_PATH: %w", err)
	}
	storagePublicURL := strings.TrimSpace(envString("STORAGE_PUBLIC_URL", "", ""))
	if err := validateStoragePublicURL(storagePublicURL); err != nil {
		return Config{}, fmt.Errorf("STORAGE_PUBLIC_URL: %w", err)
	}
	requestAllowXForwardedPath, err := envBool("REQUEST_ALLOW_X_FORWARDED_PATH", "", false)
	if err != nil {
		return Config{}, err
	}
	tusURLExpiryMS, err := envPositiveInt64("TUS_URL_EXPIRY_MS", "", int64(time.Hour/time.Millisecond))
	if err != nil {
		return Config{}, err
	}
	if tusURLExpiryMS > int64((1<<63-1)/time.Millisecond) {
		return Config{}, fmt.Errorf("TUS_URL_EXPIRY_MS is too large")
	}
	tusMaxConcurrentUploads, err := envPositiveInt("TUS_MAX_CONCURRENT_UPLOADS", "", 500)
	if err != nil {
		return Config{}, err
	}
	storageEmptyBucketMax, err := envNonNegativeInt("STORAGE_EMPTY_BUCKET_MAX", "", 200000)
	if err != nil {
		return Config{}, err
	}
	uploadFileSizeLimit, err := envPositiveInt64("UPLOAD_FILE_SIZE_LIMIT", "FILE_SIZE_LIMIT", DefaultUploadFileSizeLimit)
	if err != nil {
		return Config{}, err
	}
	uploadFileSizeLimitStandard, err := envNonNegativeInt64("UPLOAD_FILE_SIZE_LIMIT_STANDARD", "FILE_SIZE_LIMIT_STANDARD_UPLOAD", DefaultStandardUploadFileSizeLimit)
	if err != nil {
		return Config{}, err
	}
	uploadSignedURLExpirationSeconds, err := envPositiveInt64("UPLOAD_SIGNED_URL_EXPIRATION_TIME", "SIGNED_UPLOAD_URL_EXPIRATION_TIME", 60)
	if err != nil {
		return Config{}, err
	}
	if uploadSignedURLExpirationSeconds > int64((1<<63-1)/time.Second) {
		return Config{}, fmt.Errorf("UPLOAD_SIGNED_URL_EXPIRATION_TIME is too large")
	}
	requestHardLimitsEnabled, err := envBool("REQUEST_HARD_LIMITS_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	adminReturnSensitiveData, err := envBool("ADMIN_RETURN_TENANT_SENSITIVE_DATA", "", true)
	if err != nil {
		return Config{}, err
	}
	prometheusMetrics, err := envBool("PROMETHEUS_METRICS_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	vectorEnabled, err := envBool("VECTOR_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	vectorBucketProvider := strings.ToLower(strings.TrimSpace(envString("VECTOR_BUCKET_PROVIDER", "", "pgvector")))
	switch vectorBucketProvider {
	case "pgvector", "jsonb", "s3":
	default:
		return Config{}, fmt.Errorf("VECTOR_BUCKET_PROVIDER must be pgvector, jsonb, or s3")
	}
	vectorStoreMigrationsEnabled, err := envBool("VECTOR_STORE_MIGRATIONS_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	vectorDatabaseCreate, err := envBool("VECTOR_DATABASE_CREATE", "", true)
	if err != nil {
		return Config{}, err
	}
	vectorDatabaseURL := strings.TrimSpace(envString("VECTOR_DATABASE_URL", "", ""))
	if vectorDatabaseURL != "" {
		if err := validatePostgresURL(vectorDatabaseURL); err != nil {
			return Config{}, fmt.Errorf("VECTOR_DATABASE_URL: %w", err)
		}
	}
	storageS3Region := envStringAliases("STORAGE_S3_REGION", []string{"REGION"}, "us-east-1")
	vectorBucketRegion := strings.TrimSpace(envString("VECTOR_BUCKET_REGION", "", storageS3Region))
	if vectorBucketRegion == "" {
		return Config{}, fmt.Errorf("VECTOR_BUCKET_REGION must not be empty")
	}
	vectorMaxBuckets, err := envPositiveInt("VECTOR_MAX_BUCKETS", "", 10)
	if err != nil {
		return Config{}, err
	}
	vectorMaxIndexes, err := envPositiveInt("VECTOR_MAX_INDEXES", "", 20)
	if err != nil {
		return Config{}, err
	}
	icebergEnabled, err := envBool("ICEBERG_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	icebergS3DeleteEnabled, err := envBool("ICEBERG_S3_DELETE_ENABLED", "", false)
	if err != nil {
		return Config{}, err
	}
	icebergMaxCatalogs, err := envPositiveInt("ICEBERG_MAX_CATALOGS", "", 2)
	if err != nil {
		return Config{}, err
	}
	icebergMaxNamespaces, err := envPositiveInt("ICEBERG_MAX_NAMESPACES", "", 25)
	if err != nil {
		return Config{}, err
	}
	icebergMaxTables, err := envPositiveInt("ICEBERG_MAX_TABLES", "", 10)
	if err != nil {
		return Config{}, err
	}
	icebergCatalogAuthType := strings.ToLower(envString("ICEBERG_CATALOG_AUTH_TYPE", "", "sigv4"))
	if icebergCatalogAuthType != "sigv4" && icebergCatalogAuthType != "token" {
		return Config{}, fmt.Errorf("ICEBERG_CATALOG_AUTH_TYPE must be sigv4 or token, got %q", icebergCatalogAuthType)
	}
	icebergCatalogPathMode := strings.ToLower(envString("ICEBERG_CATALOG_PATH_MODE", "", IcebergCatalogPathModeWarehouse))
	if icebergCatalogPathMode != IcebergCatalogPathModeWarehouse && icebergCatalogPathMode != IcebergCatalogPathModeStandard && icebergCatalogPathMode != IcebergCatalogPathModeGlue {
		return Config{}, fmt.Errorf("ICEBERG_CATALOG_PATH_MODE must be warehouse, standard, or glue, got %q", icebergCatalogPathMode)
	}
	icebergCatalogSigV4Service := strings.ToLower(strings.TrimSpace(envString("ICEBERG_CATALOG_SIGV4_SERVICE", "", DefaultIcebergCatalogSigV4Service)))
	if !regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`).MatchString(icebergCatalogSigV4Service) {
		return Config{}, fmt.Errorf("ICEBERG_CATALOG_SIGV4_SERVICE must be a valid AWS signing service, got %q", icebergCatalogSigV4Service)
	}
	icebergBucketDetectionSuffix := strings.TrimSpace(envString("ICEBERG_BUCKET_DETECTION_SUFFIX", "", DefaultIcebergBucketDetectionSuffix))
	if icebergBucketDetectionSuffix == "" {
		return Config{}, fmt.Errorf("ICEBERG_BUCKET_DETECTION_SUFFIX must not be empty")
	}
	icebergBucketDetectionMode := strings.ToUpper(strings.TrimSpace(envString("ICEBERG_BUCKET_DETECTION_MODE", "", IcebergBucketDetectionModeBucket)))
	if icebergBucketDetectionMode != IcebergBucketDetectionModeBucket && icebergBucketDetectionMode != IcebergBucketDetectionModeFullPath {
		return Config{}, fmt.Errorf("ICEBERG_BUCKET_DETECTION_MODE must be BUCKET or FULL_PATH, got %q", icebergBucketDetectionMode)
	}
	imageTransformationEnabled, err := envBool("IMAGE_TRANSFORMATION_ENABLED", "ENABLE_IMAGE_TRANSFORMATION", false)
	if err != nil {
		return Config{}, err
	}
	imageTransformationLimitMinSize, err := envPositiveInt("IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE", "IMG_LIMITS_MIN_SIZE", 1)
	if err != nil {
		return Config{}, err
	}
	imageTransformationLimitMaxSize, err := envPositiveInt("IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE", "IMG_LIMITS_MAX_SIZE", 2000)
	if err != nil {
		return Config{}, err
	}
	if imageTransformationLimitMinSize > imageTransformationLimitMaxSize {
		return Config{}, fmt.Errorf("IMAGE_TRANSFORMATION_LIMIT_MIN_SIZE must not exceed IMAGE_TRANSFORMATION_LIMIT_MAX_SIZE")
	}
	imgproxyRequestTimeoutSeconds, err := envPositiveInt("IMGPROXY_REQUEST_TIMEOUT", "", 15)
	if err != nil {
		return Config{}, err
	}
	pgQueueEnabled, err := envBool("PG_QUEUE_ENABLE", "QUEUE_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	databaseMaxConnections, err := envPositiveInt("DATABASE_MAX_CONNECTIONS", "", DefaultDatabaseMaxConnections)
	if err != nil {
		return Config{}, err
	}
	pgQueueMaxConnections, err := envPositiveInt("PG_QUEUE_MAX_CONNECTIONS", "", DefaultPGQueueMaxConnections)
	if err != nil {
		return Config{}, err
	}
	databaseConnectionTimeout, err := envMilliseconds("DATABASE_CONNECTION_TIMEOUT", DefaultDatabaseConnectionTimeout)
	if err != nil {
		return Config{}, err
	}
	databaseStatementTimeout, err := envMilliseconds("DATABASE_STATEMENT_TIMEOUT", DefaultDatabaseStatementTimeout)
	if err != nil {
		return Config{}, err
	}
	pgQueueWorkersEnabled, err := envBoolAliases("PG_QUEUE_WORKERS_ENABLE", []string{"PG_QUEUE_ENABLE_WORKERS", "QUEUE_WORKERS_ENABLED"}, true)
	if err != nil {
		return Config{}, err
	}
	pgQueuePollInterval, err := envDuration("PG_QUEUE_POLL_INTERVAL", "QUEUE_POLL_INTERVAL", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	pgQueueRetryLimit, err := envPositiveInt("PG_QUEUE_RETRY_LIMIT", "QUEUE_RETRY_LIMIT", 20)
	if err != nil {
		return Config{}, err
	}
	pgQueueArchiveCompletedAfterSeconds, err := envPositiveInt("PG_QUEUE_ARCHIVE_COMPLETED_AFTER_SECONDS", "", DefaultPGQueueArchiveCompletedAfterSeconds)
	if err != nil {
		return Config{}, err
	}
	pgQueueDeleteAfterDays, err := envPositiveInt("PG_QUEUE_DELETE_AFTER_DAYS", "", DefaultPGQueueDeleteAfterDays)
	if err != nil {
		return Config{}, err
	}
	// Zero means the optional hours override is absent. When supplied, native
	// pg-boss gives it precedence over PG_QUEUE_DELETE_AFTER_DAYS.
	pgQueueDeleteAfterHours, err := envNonNegativeInt("PG_QUEUE_DELETE_AFTER_HOURS", "", 0)
	if err != nil {
		return Config{}, err
	}
	pgQueueRetentionDays, err := envPositiveInt("PG_QUEUE_RETENTION_DAYS", "", DefaultPGQueueRetentionDays)
	if err != nil {
		return Config{}, err
	}
	pgQueueTenantBatchSize, err := envPositiveInt("PG_QUEUE_TENANT_BATCH_SIZE", "", 32)
	if err != nil {
		return Config{}, err
	}
	pgQueueTenantJobLimit, err := envPositiveInt("PG_QUEUE_TENANT_JOB_LIMIT", "", 16)
	if err != nil {
		return Config{}, err
	}
	pgQueueTenantConcurrency, err := envPositiveInt("PG_QUEUE_TENANT_CONCURRENCY", "", 2)
	if err != nil {
		return Config{}, err
	}
	pgQueueTenantConnectTimeout, err := envDuration("PG_QUEUE_TENANT_CONNECT_TIMEOUT", "", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	workerHealthStaleAfter, err := envDuration("WORKER_HEALTH_STALE_AFTER", "", 2*time.Minute)
	if err != nil {
		return Config{}, err
	}
	dbBootstrapOnStartup, err := envBool("DB_BOOTSTRAP_ON_STARTUP", "", true)
	if err != nil {
		return Config{}, err
	}
	dbBootstrapRepair, err := envBool("DB_BOOTSTRAP_REPAIR", "", false)
	if err != nil {
		return Config{}, err
	}
	dbMigrationAcknowledgeNoRollback, err := envBool("DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK", "", false)
	if err != nil {
		return Config{}, err
	}
	migrationStrategy := strings.ToLower(envString("DB_MIGRATIONS_STRATEGY", "", "on_request"))
	if migrationStrategy != "on_request" && migrationStrategy != "progressive" && migrationStrategy != "full_fleet" {
		return Config{}, fmt.Errorf("DB_MIGRATIONS_STRATEGY must be on_request, progressive, or full_fleet, got %q", migrationStrategy)
	}
	migrationBatchSize, err := envPositiveInt("DB_MIGRATIONS_BATCH_SIZE", "", 200)
	if err != nil {
		return Config{}, err
	}
	migrationPollInterval, err := envDuration("DB_MIGRATIONS_POLL_INTERVAL", "", 5*time.Second)
	if err != nil {
		return Config{}, err
	}
	tenantJWKS, err := envJWKS("JWT_JWKS")
	if err != nil {
		return Config{}, err
	}
	urlSigningJWKType := strings.ToUpper(envString("AUTH_URL_SIGNING_JWK_TYPE", "", "HS512"))
	if urlSigningJWKType != "HS512" && urlSigningJWKType != "ES256" {
		return Config{}, fmt.Errorf("AUTH_URL_SIGNING_JWK_TYPE must be HS512 or ES256, got %q", urlSigningJWKType)
	}

	cfg := Config{
		Host:                                envString("SERVER_HOST", "HOST", defaultHost),
		Port:                                port,
		AdminPort:                           adminPort,
		Version:                             envString("VERSION", "", defaultVersion),
		MultiTenant:                         multiTenant,
		RequestXForwardedHostRegexp:         forwardedHostRegexp,
		DatabaseURL:                         envString("DATABASE_URL", "", ""),
		DatabaseMaxConnections:              databaseMaxConnections,
		DatabaseConnectionTimeout:           databaseConnectionTimeout,
		DatabaseStatementTimeout:            databaseStatementTimeout,
		StorageBackend:                      strings.ToLower(envString("STORAGE_BACKEND", "", "s3")),
		StorageFileRoot:                     envStringAliases("STORAGE_FILE_ROOT", []string{"STORAGE_FILE_BACKEND_PATH", "FILE_STORAGE_ROOT", "FILE_STORAGE_BACKEND_PATH"}, "/var/lib/storage"),
		StorageS3Bucket:                     envStringAliases("STORAGE_S3_BUCKET", []string{"GLOBAL_S3_BUCKET"}, ""),
		StorageS3Endpoint:                   envStringAliases("STORAGE_S3_ENDPOINT", []string{"GLOBAL_S3_ENDPOINT"}, ""),
		StorageS3Region:                     storageS3Region,
		StorageS3ForcePath:                  forcePathStyle,
		AWSAccessKeyID:                      envString("AWS_ACCESS_KEY_ID", "", ""),
		AWSSecretAccessKey:                  envString("AWS_SECRET_ACCESS_KEY", "", ""),
		AWSSessionToken:                     envString("AWS_SESSION_TOKEN", "", ""),
		S3ProtocolEnabled:                   s3ProtocolEnabled,
		S3ProtocolAccessKeyID:               envString("S3_PROTOCOL_ACCESS_KEY_ID", "", ""),
		S3ProtocolAccessKeySecret:           envString("S3_PROTOCOL_ACCESS_KEY_SECRET", "", ""),
		S3ProtocolNonCanonicalHostHeader:    strings.TrimSpace(envString("S3_PROTOCOL_NON_CANONICAL_HOST_HEADER", "", "")),
		AnonKey:                             envString("ANON_KEY", "", ""),
		ServiceKey:                          envString("SERVICE_KEY", "", ""),
		JWTSecret:                           envString("AUTH_JWT_SECRET", "PGRST_JWT_SECRET", ""),
		JWTAlgorithm:                        envString("AUTH_JWT_ALGORITHM", "PGRST_JWT_ALGORITHM", "HS256"),
		EncryptionKey:                       envString("AUTH_ENCRYPTION_KEY", "ENCRYPTION_KEY", ""),
		TenantJWKS:                          tenantJWKS,
		URLSigningJWKType:                   urlSigningJWKType,
		StorageEmptyBucketMax:               storageEmptyBucketMax,
		UploadFileSizeLimit:                 uploadFileSizeLimit,
		UploadFileSizeLimitStandard:         uploadFileSizeLimitStandard,
		UploadSignedURLExpiration:           time.Duration(uploadSignedURLExpirationSeconds) * time.Second,
		RequestHardLimitsEnabled:            requestHardLimitsEnabled,
		TenantID:                            envString("PROJECT_REF", "TENANT_ID", "storage-single-tenant"),
		TUSUseFileVersionSeparator:          fileVersionSeparator,
		TUSURLPath:                          tusURLPath,
		TUSURLExpiry:                        time.Duration(tusURLExpiryMS) * time.Millisecond,
		TUSMaxConcurrentUploads:             tusMaxConcurrentUploads,
		StoragePublicURL:                    storagePublicURL,
		RequestAllowXForwardedPath:          requestAllowXForwardedPath,
		IsProduction:                        envString("NODE_ENV", "", "") == "production",
		PrometheusMetricsEnabled:            prometheusMetrics,
		CDNPurgeEndpointURL:                 envString("CDN_PURGE_ENDPOINT_URL", "", ""),
		CDNPurgeEndpointKey:                 envString("CDN_PURGE_ENDPOINT_KEY", "", ""),
		VectorEnabled:                       vectorEnabled,
		VectorBucketProvider:                vectorBucketProvider,
		VectorS3Buckets:                     splitCSV(envString("VECTOR_S3_BUCKETS", "", "")),
		VectorBucketRegion:                  vectorBucketRegion,
		VectorBucketEndpoint:                strings.TrimRight(strings.TrimSpace(envString("VECTOR_BUCKET_ENDPOINT", "", "")), "/"),
		VectorDatabaseURL:                   vectorDatabaseURL,
		VectorDatabaseCreate:                vectorDatabaseCreate,
		VectorStoreMigrationsEnabled:        vectorStoreMigrationsEnabled,
		VectorMaxBuckets:                    vectorMaxBuckets,
		VectorMaxIndexes:                    vectorMaxIndexes,
		IcebergEnabled:                      icebergEnabled,
		IcebergWarehouse:                    envString("ICEBERG_WAREHOUSE", "", ""),
		IcebergShards:                       splitCSV(envString("ICEBERG_SHARDS", "", "")),
		IcebergCatalogURL:                   strings.TrimRight(envString("ICEBERG_CATALOG_URL", "", "https://s3tables.ap-southeast-1.amazonaws.com/iceberg/v1"), "/"),
		IcebergCatalogAuthType:              icebergCatalogAuthType,
		IcebergCatalogToken:                 envString("ICEBERG_CATALOG_AUTH_TOKEN", "", ""),
		IcebergCatalogPathMode:              icebergCatalogPathMode,
		IcebergCatalogSigV4Service:          icebergCatalogSigV4Service,
		IcebergMaxCatalogs:                  icebergMaxCatalogs,
		IcebergMaxNamespaces:                icebergMaxNamespaces,
		IcebergMaxTables:                    icebergMaxTables,
		IcebergS3DeleteEnabled:              icebergS3DeleteEnabled,
		IcebergBucketDetectionSuffix:        icebergBucketDetectionSuffix,
		IcebergBucketDetectionMode:          icebergBucketDetectionMode,
		AdminAPIKeys:                        splitCSV(envString("SERVER_ADMIN_API_KEYS", "ADMIN_API_KEYS", "")),
		AdminReturnSensitiveData:            adminReturnSensitiveData,
		ImageTransformationEnabled:          imageTransformationEnabled,
		ImageTransformationLimitMinSize:     imageTransformationLimitMinSize,
		ImageTransformationLimitMaxSize:     imageTransformationLimitMaxSize,
		ImgproxyURL:                         strings.TrimRight(envString("IMGPROXY_URL", "", ""), "/"),
		ImgproxyRequestTimeout:              time.Duration(imgproxyRequestTimeoutSeconds) * time.Second,
		RenderSourceURL:                     strings.TrimRight(envString("RENDER_SOURCE_URL", "", ""), "/"),
		PGQueueEnabled:                      pgQueueEnabled,
		PGQueueConnectionURL:                strings.TrimSpace(envString("PG_QUEUE_CONNECTION_URL", "", "")),
		PGQueueMaxConnections:               pgQueueMaxConnections,
		PGQueueWorkersEnabled:               pgQueueWorkersEnabled,
		PGQueuePollInterval:                 pgQueuePollInterval,
		PGQueueRetryLimit:                   pgQueueRetryLimit,
		PGQueueArchiveCompletedAfterSeconds: pgQueueArchiveCompletedAfterSeconds,
		PGQueueDeleteAfterDays:              pgQueueDeleteAfterDays,
		PGQueueDeleteAfterHours:             pgQueueDeleteAfterHours,
		PGQueueRetentionDays:                pgQueueRetentionDays,
		PGQueueTenantBatchSize:              pgQueueTenantBatchSize,
		PGQueueTenantJobLimit:               pgQueueTenantJobLimit,
		PGQueueTenantConcurrency:            pgQueueTenantConcurrency,
		PGQueueTenantConnectTimeout:         pgQueueTenantConnectTimeout,
		WorkerHealthPort:                    workerHealthPort,
		WorkerHealthStaleAfter:              workerHealthStaleAfter,
		DBBootstrapOnStartup:                dbBootstrapOnStartup,
		DBBootstrapRepair:                   dbBootstrapRepair,
		DBMigrationSourceFingerprint:        strings.TrimSpace(envString("DB_MIGRATION_SOURCE_FINGERPRINT", "", "")),
		DBMigrationBackupReference:          strings.TrimSpace(envString("DB_MIGRATION_BACKUP_REFERENCE", "", "")),
		DBMigrationAcknowledgeNoRollback:    dbMigrationAcknowledgeNoRollback,
		DBMigrationStrategy:                 migrationStrategy,
		DBMigrationBatchSize:                migrationBatchSize,
		DBMigrationPollInterval:             migrationPollInterval,
		WebhookURL:                          strings.TrimRight(envString("WEBHOOK_URL", "", ""), "/"),
		WebhookAPIKey:                       envString("WEBHOOK_API_KEY", "", ""),
	}

	if cfg.StorageBackend != "s3" && cfg.StorageBackend != "file" {
		return Config{}, fmt.Errorf("STORAGE_BACKEND must be s3 or file, got %q", cfg.StorageBackend)
	}
	if (cfg.AWSAccessKeyID == "") != (cfg.AWSSecretAccessKey == "") {
		return Config{}, fmt.Errorf("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be configured together")
	}
	if cfg.AWSSessionToken != "" && cfg.AWSAccessKeyID == "" {
		return Config{}, fmt.Errorf("AWS_SESSION_TOKEN requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	if (cfg.S3ProtocolAccessKeyID == "") != (cfg.S3ProtocolAccessKeySecret == "") {
		return Config{}, fmt.Errorf("S3_PROTOCOL_ACCESS_KEY_ID and S3_PROTOCOL_ACCESS_KEY_SECRET must be configured together")
	}
	if cfg.MultiTenant && strings.TrimSpace(cfg.EncryptionKey) == "" {
		return Config{}, fmt.Errorf("AUTH_ENCRYPTION_KEY is required when MULTI_TENANT=true")
	}
	if cfg.MultiTenant && cfg.RequestXForwardedHostRegexp == nil {
		return Config{}, fmt.Errorf("REQUEST_X_FORWARDED_HOST_REGEXP with a tenant capture group is required when MULTI_TENANT=true")
	}
	if cfg.VectorBucketProvider == "pgvector" && !cfg.MultiTenant && (cfg.VectorEnabled || cfg.VectorStoreMigrationsEnabled) && cfg.VectorDatabaseURL == "" {
		return Config{}, fmt.Errorf("VECTOR_DATABASE_URL is required when VECTOR_BUCKET_PROVIDER=pgvector in single-tenant mode")
	}
	if cfg.WorkerHealthStaleAfter <= cfg.PGQueuePollInterval {
		return Config{}, fmt.Errorf("WORKER_HEALTH_STALE_AFTER must be greater than PG_QUEUE_POLL_INTERVAL")
	}
	return cfg, nil
}

func validatePostgresURL(value string) error {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Host == "" || parsed.Opaque != "" {
		return fmt.Errorf("must be an absolute postgres or postgresql URL")
	}
	if parsed.Fragment != "" {
		return fmt.Errorf("must not contain a fragment")
	}
	return nil
}

// NormalizeTUSURLPath validates the externally visible TUS base path and
// returns it without trailing slashes. Restricting it to a clean absolute path
// prevents a configured path from turning a Location header into a network-path
// reference or from injecting response headers.
func NormalizeTUSURLPath(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		value = DefaultTUSURLPath
	}
	value = strings.TrimRight(value, "/")
	if value == "" || value == "/" {
		return "", fmt.Errorf("must be an absolute non-root path")
	}
	if !strings.HasPrefix(value, "/") || strings.HasPrefix(value, "//") {
		return "", fmt.Errorf("must start with exactly one slash")
	}
	if hasURLPathControl(value) || strings.ContainsAny(value, `\\?#`) {
		return "", fmt.Errorf("contains an unsafe character")
	}
	decoded, err := url.PathUnescape(value)
	if err != nil {
		return "", fmt.Errorf("contains invalid escaping: %w", err)
	}
	if hasURLPathControl(decoded) || strings.ContainsAny(decoded, `\\?#`) ||
		strings.Count(decoded, "/") != strings.Count(value, "/") || path.Clean(decoded) != decoded {
		return "", fmt.Errorf("must be a clean path without encoded separators or dot segments")
	}
	return value, nil
}

func hasURLPathControl(value string) bool {
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func validateStoragePublicURL(value string) error {
	if value == "" {
		return nil
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https")
	}
	if parsed.Host == "" || parsed.User != nil || hasURLPathControl(value) {
		return fmt.Errorf("must be an absolute URL without user information")
	}
	return nil
}

func envJWKS(key string) (json.RawMessage, error) {
	value := strings.TrimSpace(envString(key, "", ""))
	if value == "" {
		return nil, nil
	}
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := json.Unmarshal([]byte(value), &set); err != nil || set.Keys == nil {
		return nil, fmt.Errorf("%s must be a JSON object containing a keys array", key)
	}
	for _, keyJSON := range set.Keys {
		var object map[string]json.RawMessage
		if err := json.Unmarshal(keyJSON, &object); err != nil || object == nil {
			return nil, fmt.Errorf("%s keys must contain JSON objects", key)
		}
	}
	return json.RawMessage(value), nil
}

func splitCSV(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			values = append(values, item)
		}
	}
	return values
}

func (c Config) Address() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
}

func (c Config) AdminAddress() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.AdminPort))
}

func envString(key, fallback, defaultValue string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	if fallback != "" {
		if value, ok := os.LookupEnv(fallback); ok && value != "" {
			return value
		}
	}
	return defaultValue
}

func envStringAliases(key string, fallbacks []string, defaultValue string) string {
	if value, ok := os.LookupEnv(key); ok && value != "" {
		return value
	}
	for _, fallback := range fallbacks {
		if value, ok := os.LookupEnv(fallback); ok && value != "" {
			return value
		}
	}
	return defaultValue
}

func envPort(key, fallback string, defaultValue int) (int, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	port, err := strconv.Atoi(value)
	if err != nil || port < 1 || port > 65535 {
		return 0, fmt.Errorf("%s must be a valid TCP port, got %q", key, value)
	}
	return port, nil
}

func envBool(key, fallback string, defaultValue bool) (bool, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean, got %q", key, value)
	}
	return parsed, nil
}

func envBoolAliases(key string, fallbacks []string, defaultValue bool) (bool, error) {
	value := ""
	if candidate, ok := os.LookupEnv(key); ok && candidate != "" {
		value = candidate
	} else {
		for _, fallback := range fallbacks {
			if candidate, ok := os.LookupEnv(fallback); ok && candidate != "" {
				value = candidate
				break
			}
		}
	}
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean, got %q", key, value)
	}
	return parsed, nil
}

func envDuration(key, fallback string, defaultValue time.Duration) (time.Duration, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration, got %q", key, value)
	}
	return parsed, nil
}

// envMilliseconds matches native Storage's numeric timeout environment
// contract. Zero is meaningful and disables the corresponding timeout.
func envMilliseconds(key string, defaultValue time.Duration) (time.Duration, error) {
	value := envString(key, "", "")
	if value == "" {
		return defaultValue, nil
	}
	milliseconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || milliseconds < 0 || milliseconds > int64((1<<63-1)/time.Millisecond) {
		return 0, fmt.Errorf("%s must be a non-negative millisecond integer, got %q", key, value)
	}
	return time.Duration(milliseconds) * time.Millisecond, nil
}

func envPositiveInt(key, fallback string, defaultValue int) (int, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, value)
	}
	return parsed, nil
}

func envNonNegativeInt(key, fallback string, defaultValue int) (int, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", key, value)
	}
	return parsed, nil
}

func envPositiveInt64(key, fallback string, defaultValue int64) (int64, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 1 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, value)
	}
	return parsed, nil
}

func envNonNegativeInt64(key, fallback string, defaultValue int64) (int64, error) {
	value := envString(key, fallback, "")
	if value == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", key, value)
	}
	return parsed, nil
}
