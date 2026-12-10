package server

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/contract"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/iceberg"
	"github.com/zhangjunzhao/go-storage/internal/queue"
	"github.com/zhangjunzhao/go-storage/internal/s3auth"
	"github.com/zhangjunzhao/go-storage/internal/storage"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

type Server struct {
	config         config.Config
	service        *storage.Service
	control        *storage.Service
	admin          bool
	started        time.Time
	metrics        *httpMetrics
	vectors        *vector.Service
	iceberg        *iceberg.Service
	queueDB        *database.Pool
	externalQueue  bool
	tenantMu       sync.Mutex
	tenantServices map[string]*storage.Service
}

const (
	tenantUpdateChannel  = "tenants_update"
	metricsUpdateChannel = "storage_metrics_update"
)

func New(cfg config.Config, services ...*storage.Service) *Server {
	return newServer(cfg, nil, false, services...)
}

// NewWithQueueDatabase wires the pg-boss database selected by
// PG_QUEUE_CONNECTION_URL without changing the Storage metadata/control pool.
func NewWithQueueDatabase(cfg config.Config, queueDB *database.Pool, services ...*storage.Service) *Server {
	return newServer(cfg, queueDB, true, services...)
}

// NewWithQueueAndVectorDatabase keeps logical Vector metadata in the Storage
// database while routing single-tenant pgvector tables to the dedicated pool.
// Multitenant callers intentionally do not use this constructor: tenantServer
// binds physical vectors to each tenant data database.
func NewWithQueueAndVectorDatabase(cfg config.Config, queueDB, vectorDB *database.Pool, services ...*storage.Service) *Server {
	result := newServer(cfg, queueDB, true, services...)
	if cfg.VectorEnabled && !cfg.MultiTenant && result.service != nil {
		result.vectors = newVectorService(cfg, result.service.Database(), result.service.Database(), vectorDB)
	}
	return result
}

func newServer(cfg config.Config, queueDB *database.Pool, externalQueue bool, services ...*storage.Service) *Server {
	var service *storage.Service
	if len(services) > 0 {
		service = services[0]
	}
	if service != nil && queueDB == nil {
		queueDB = service.Database()
		externalQueue = false
	}
	if service != nil && queueDB == service.Database() {
		externalQueue = false
	}
	result := &Server{config: cfg, service: service, control: service, queueDB: queueDB, externalQueue: externalQueue, started: time.Now().UTC(), metrics: newHTTPMetrics(), tenantServices: map[string]*storage.Service{}}
	// A multitenant root owns only the control plane. Constructing a pgvector
	// service here would run tenant data-plane readiness/bootstrap against the
	// control database. tenantServer wires the real tenant data database and the
	// control coordination database after resolving the tenant.
	if cfg.VectorEnabled && service != nil && !cfg.MultiTenant {
		result.vectors = newVectorService(cfg, service.Database(), service.Database(), service.Database())
	}
	if cfg.IcebergEnabled && service != nil {
		if cfg.MultiTenant {
			// The root multitenant server never serves data directly, but building
			// the client here makes invalid external-Catalog configuration fail the
			// process readiness check before listeners open.
			result.iceberg = iceberg.NewTenant(service.Database(), service.Database(), cfg)
		} else {
			result.iceberg = iceberg.New(service.Database(), cfg)
		}
		if cfg.PGQueueEnabled {
			result.iceberg.SetDeletionQueue(result.controlQueue(cfg))
		}
	}
	return result
}

func newVectorService(cfg config.Config, dataDB, coordinationDB, physicalDB *database.Pool) *vector.Service {
	return vector.NewWithOptions(dataDB, vector.Options{
		Backend:          vector.Backend(cfg.VectorBucketProvider),
		TenantID:         cfg.TenantID,
		MaxBuckets:       cfg.VectorMaxBuckets,
		MaxIndexes:       cfg.VectorMaxIndexes,
		StoreMigrations:  cfg.VectorStoreMigrationsEnabled,
		LimitsConfigured: cfg.MultiTenant || cfg.VectorMaxBuckets > 0 || cfg.VectorMaxIndexes > 0,
		S3Buckets:        cfg.VectorS3Buckets,
		S3Region:         cfg.VectorBucketRegion,
		S3Endpoint:       cfg.VectorBucketEndpoint,
		AWSAccessKeyID:   cfg.AWSAccessKeyID,
		AWSSecretKey:     cfg.AWSSecretAccessKey,
		AWSSessionToken:  cfg.AWSSessionToken,
		CoordinationDB:   coordinationDB,
		VectorDB:         physicalDB,
		MultiTenant:      cfg.MultiTenant,
	})
}
func NewAdmin(cfg config.Config, services ...*storage.Service) *Server {
	result := New(cfg, services...)
	result.admin = true
	return result
}

func NewAdminWithQueueDatabase(cfg config.Config, queueDB *database.Pool, services ...*storage.Service) *Server {
	result := NewWithQueueDatabase(cfg, queueDB, services...)
	result.admin = true
	return result
}

// UseHTTPMetricsFrom makes this server expose the same in-process HTTP metric
// registry as source. The storage-api entrypoint uses it for the multitenant
// Admin listener, whose /metrics endpoint is the only public exporter for data
// requests handled by the sibling data listener. Call it before serving this
// server's Handler.
func (s *Server) UseHTTPMetricsFrom(source *Server) {
	if s == nil || source == nil || source.metrics == nil {
		return
	}
	s.metrics = source.metrics
}

func (s *Server) controlQueue(cfg config.Config) *queue.Queue {
	if s.externalQueue {
		return queue.NewWithQueueDatabase(s.control.Database(), s.queueDB, cfg)
	}
	return queue.New(s.control.Database(), cfg)
}

func (s *Server) dataQueue(db *database.Pool, cfg config.Config) *queue.Queue {
	if s.externalQueue {
		return queue.NewWithQueueDatabase(s.control.Database(), s.queueDB, cfg)
	}
	return queue.New(db, cfg)
}

func (s *Server) queueDatabase() *database.Pool {
	if s.queueDB != nil {
		return s.queueDB
	}
	return s.service.Database()
}

// Ready is called by the process entrypoint before opening network listeners.
func (s *Server) Ready() error {
	if s.config.ImageTransformationEnabled && (s.config.ImgproxyURL == "" || s.config.RenderSourceURL == "") {
		return fmt.Errorf("image transformation requires IMGPROXY_URL and RENDER_SOURCE_URL")
	}
	if s.config.PrometheusMetricsEnabled && s.service != nil && s.service.Database() != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := s.loadHTTPMetricSettings(ctx); err != nil {
			return fmt.Errorf("load HTTP metrics configuration: %w", err)
		}
	}
	if s.config.IcebergEnabled && s.iceberg != nil {
		if err := s.iceberg.Ready(); err != nil {
			return fmt.Errorf("initialize Iceberg: %w", err)
		}
	}
	if s.config.VectorEnabled && s.vectors != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := s.vectors.Ready(ctx); err != nil {
			return fmt.Errorf("initialize Vector: %w", err)
		}
	}
	return nil
}

// ListenForTenantUpdates invalidates locally cached tenant pools when another
// API/Admin process changes or removes a tenant. Requests still read the
// control record on every route, so missed notifications degrade safely to a
// fresh control-plane lookup rather than stale authorization.
func (s *Server) ListenForTenantUpdates(ctx context.Context) error {
	if !s.config.MultiTenant || s.control == nil {
		return nil
	}
	return s.control.Database().Listen(ctx, tenantUpdateChannel, s.invalidateTenant)
}

// ListenForMetricUpdates keeps the process-local HTTP metric registry in sync
// with Admin changes made by another API/Admin replica. The database migration
// installs a statement-level trigger that publishes this channel after every
// registry mutation.
func (s *Server) ListenForMetricUpdates(ctx context.Context) error {
	return s.listenForMetricUpdates(ctx, nil)
}

func (s *Server) listenForMetricUpdates(ctx context.Context, afterListen func() error) error {
	if !s.config.PrometheusMetricsEnabled || s.service == nil || s.service.Database() == nil {
		return nil
	}

	listenerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var reloadMu sync.Mutex
	var reloadErr error
	err := s.service.Database().ListenReady(listenerCtx, metricsUpdateChannel, func() error {
		if afterListen != nil {
			if err := afterListen(); err != nil {
				return err
			}
		}
		if _, err := s.loadHTTPMetricSettings(listenerCtx); err != nil {
			return fmt.Errorf("load HTTP metrics configuration: %w", err)
		}
		return nil
	}, func(string) {
		if _, loadErr := s.loadHTTPMetricSettings(listenerCtx); loadErr != nil {
			if listenerCtx.Err() != nil {
				return
			}
			reloadMu.Lock()
			if reloadErr == nil {
				reloadErr = loadErr
			}
			reloadMu.Unlock()
			cancel()
		}
	})
	reloadMu.Lock()
	defer reloadMu.Unlock()
	if reloadErr != nil {
		return fmt.Errorf("reload HTTP metrics configuration: %w", reloadErr)
	}
	return err
}

func (s *Server) invalidateTenant(tenantID string) {
	// Native triggers JSON-quote the id before publishing it. Keep accepting
	// the former raw payload as well so mixed-version processes can coexist.
	if strings.HasPrefix(tenantID, `"`) {
		var decoded string
		if json.Unmarshal([]byte(tenantID), &decoded) == nil {
			tenantID = decoded
		}
	}
	if tenantID == "" {
		return
	}
	prefix := tenantID + "\x00"
	stale := []*storage.Service{}
	s.tenantMu.Lock()
	for key, service := range s.tenantServices {
		if strings.HasPrefix(key, prefix) {
			delete(s.tenantServices, key)
			if service.Database() != s.service.Database() {
				stale = append(stale, service)
			}
		}
	}
	s.tenantMu.Unlock()
	for _, service := range stale {
		service.Database().Close()
	}
}
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" && r.Method == http.MethodGet && s.config.PrometheusMetricsEnabled {
			// Native multitenant data apps collect request metrics but do not
			// expose the fleet registry publicly; only the separately deployed
			// Admin app owns that endpoint. Single-tenant keeps its local endpoint.
			if s.config.MultiTenant && !s.admin {
				s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
				return
			}
			s.metrics.write(w)
			return
		}
		start := time.Now()
		capture := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		if s.config.MultiTenant && !s.admin && s.config.RequestXForwardedHostRegexp == nil {
			s.writeError(capture, http.StatusServiceUnavailable, "503", "InvalidTenant", "multitenant routing is not configured")
			return
		}
		target := s
		if s.config.MultiTenant && !s.admin && s.config.RequestXForwardedHostRegexp != nil {
			var err error
			target, err = s.tenantServer(r)
			if err != nil {
				if !s.writeDatabaseDependencyError(capture, err, true) {
					s.writeError(capture, http.StatusBadRequest, "400", "InvalidTenant", err.Error())
				}
				if s.config.PrometheusMetricsEnabled && r.URL.Path != "/metrics" {
					s.metrics.observe(r.Method, metricsRouteForTUS(r.URL.Path, s.config.TUSURLPath), capture.status, time.Since(start))
				}
				return
			}
		}
		target.serveHTTP(capture, r)
		if s.config.PrometheusMetricsEnabled && r.URL.Path != "/metrics" {
			s.metrics.observe(r.Method, metricsRouteForTUS(r.URL.Path, target.config.TUSURLPath), capture.status, time.Since(start))
		}
	})
}

// tenantServer selects the authenticated tenant runtime from the configured
// forwarded-host capture. It deliberately resolves the current control-plane
// record for every request so tenant updates take effect without a process
// restart, while database pools are reused by (tenant, URL).
func (s *Server) tenantServer(r *http.Request) (*Server, error) {
	var tenantID string
	host := r.Header.Get("X-Forwarded-Host")
	switch {
	case host != "":
		match := s.config.RequestXForwardedHostRegexp.FindStringSubmatch(host)
		if len(match) < 2 || match[1] == "" {
			return nil, errors.New("X-Forwarded-Host header does not match regular expression")
		}
		tenantID = match[1]
	case renderSourceTenant(r) != "":
		tenantID = renderSourceTenant(r)
	default:
		return nil, errors.New("X-Forwarded-Host header is not a string")
	}
	tenant, err := controlplane.LoadTenant(r.Context(), s.control.Database(), s.config.EncryptionKey, tenantID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, errors.New("tenant not found")
		}
		return nil, err
	}
	cfg, err := tenant.RuntimeConfig(r.Context(), s.control.Database(), s.config)
	if err != nil {
		return nil, fmt.Errorf("load tenant runtime configuration: %w", err)
	}
	if cfg.DatabaseURL == "" || cfg.JWTSecret == "" {
		return nil, errors.New("tenant configuration is incomplete")
	}
	if s.config.DBMigrationStrategy == "on_request" && !s.tenantMigrationCurrent(r.Context(), tenantID) {
		if err := s.migrateTenantNow(r.Context(), tenantID); err != nil {
			if errors.Is(err, database.ErrUnsafeMigrationSource) {
				return nil, errors.New("tenant database migration requires operator approval")
			}
			return nil, fmt.Errorf("migrate tenant: %w", err)
		}
	}
	if s.config.DBMigrationStrategy == "progressive" && !s.tenantMigrationCurrent(r.Context(), tenantID) && s.config.PGQueueEnabled {
		if err := s.controlQueue(s.config).EnqueueTenantMigration(r.Context(), tenantID, adminMigrationVersion); err != nil {
			return nil, fmt.Errorf("schedule tenant migration: %w", err)
		}
	}
	maxConnections := 0
	if tenant.MaxConnections != nil {
		maxConnections = *tenant.MaxConnections
	}
	fileSizeLimit := int64(0)
	if cfg.TenantFileSizeLimit != nil {
		fileSizeLimit = *cfg.TenantFileSizeLimit
	}
	deleteObjectsLimit := 0
	if cfg.TenantDeleteObjectsLimit != nil {
		deleteObjectsLimit = *cfg.TenantDeleteObjectsLimit
	}
	key := tenantID + "\x00" + tenant.DatabaseURL + "\x00" + cfg.DatabaseURL + "\x00" + strconv.Itoa(maxConnections) +
		"\x00" + strconv.FormatInt(fileSizeLimit, 10) + "\x00" + strconv.Itoa(deleteObjectsLimit) +
		"\x00" + strings.Join(cfg.TenantDisableEvents, "\x1f")
	s.tenantMu.Lock()
	service := s.tenantServices[key]
	s.tenantMu.Unlock()
	if service == nil {
		db := s.service.Database()
		if cfg.DatabaseURL != s.config.DatabaseURL || tenant.MaxConnections != nil {
			var err error
			databaseMaxConnections := cfg.DatabaseMaxConnections
			if databaseMaxConnections <= 0 {
				databaseMaxConnections = config.DefaultDatabaseMaxConnections
			}
			maxConnectionLimit := &databaseMaxConnections
			overrideDSNMax := false
			if tenant.MaxConnections != nil {
				maxConnectionLimit = tenant.MaxConnections
				overrideDSNMax = true
			}
			db, err = database.OpenWithOptions(r.Context(), cfg.DatabaseURL, database.OpenOptions{
				MaxConnections:             maxConnectionLimit,
				MaxConnectionsOverridesDSN: overrideDSNMax,
				ConnectionTimeout:          &cfg.DatabaseConnectionTimeout,
				StatementTimeout:           &cfg.DatabaseStatementTimeout,
			})
			if err != nil {
				return nil, &tenantDatabaseError{"tenant database unavailable", err}
			}
		}
		migrationDB := db
		if tenant.DatabaseURL != cfg.DatabaseURL {
			maxMigrationConnections := 1
			migrationDB, err = database.OpenWithOptions(r.Context(), tenant.DatabaseURL, database.OpenOptions{
				MaxConnections:    &maxMigrationConnections,
				ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
				StatementTimeout:  &cfg.DatabaseStatementTimeout,
			})
			if err != nil {
				if db != s.service.Database() {
					db.Close()
				}
				return nil, &tenantDatabaseError{"tenant migration database unavailable", err}
			}
			defer migrationDB.Close()
		}
		if err := controlplane.VerifySameStorageDatabase(r.Context(), migrationDB, db); err != nil {
			if db != s.service.Database() {
				db.Close()
			}
			return nil, &tenantDatabaseError{"tenant database target is not ready", err}
		}
		candidate := s.service.ForTenant(db, tenantID)
		candidate.SetTenantLimits(cfg.TenantFileSizeLimit, cfg.TenantDeleteObjectsLimit)
		candidate.SetLifecycleEventSink(s.dataQueue(db, cfg))
		s.tenantMu.Lock()
		if existing := s.tenantServices[key]; existing != nil {
			service = existing
			if db != s.service.Database() {
				db.Close()
			}
		} else {
			s.tenantServices[key] = candidate
			service = candidate
		}
		s.tenantMu.Unlock()
	}
	result := newServer(cfg, s.queueDB, s.externalQueue, service)
	result.started = s.started
	result.metrics = s.metrics
	result.control = s.control
	if cfg.VectorEnabled {
		result.vectors = newVectorService(cfg, service.Database(), s.control.Database(), service.Database())
	}
	if cfg.IcebergEnabled {
		result.iceberg = iceberg.NewTenant(s.control.Database(), service.Database(), cfg)
		if cfg.PGQueueEnabled {
			result.iceberg.SetDeletionQueue(s.controlQueue(cfg))
		}
		if err := result.iceberg.Ready(); err != nil {
			return nil, fmt.Errorf("initialize tenant Iceberg: %w", err)
		}
	} else {
		result.iceberg = nil
	}
	if cfg.VectorEnabled && result.vectors != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := result.vectors.Ready(ctx); err != nil {
			return nil, fmt.Errorf("initialize tenant Vector: %w", err)
		}
	}
	return result, nil
}

// renderSourceTenantPattern limits the tenant identifier accepted on a render source URL.
var renderSourceTenantPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

// renderSourceTenant names the tenant of an image-transformation source request. imgproxy
// fetches the source object from this service directly, without the gateway that sets
// X-Forwarded-Host, so handleRender puts the tenant into the signed source URL. Only a signed
// download may name its tenant this way: the token is then verified with that tenant's URL
// signing key, so the parameter selects the key and cannot grant access by itself.
func renderSourceTenant(r *http.Request) string {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return ""
	}
	if !strings.HasPrefix(r.URL.Path, "/object/sign/") {
		return ""
	}
	query := r.URL.Query()
	if query.Get("token") == "" {
		return ""
	}
	tenant := query.Get(renderSourceTenantParam)
	if !renderSourceTenantPattern.MatchString(tenant) {
		return ""
	}
	return tenant
}

func applyTenantFeatureConfig(cfg *config.Config, values map[string]any) {
	features, ok := values["features"].(map[string]any)
	if !ok {
		return
	}
	// Native Storage allows a tenant feature to enable Iceberg even when the
	// global switch is off, and always takes multitenant resource limits from
	// the tenant record when present.
	if feature, ok := features["icebergCatalog"].(map[string]any); ok {
		if enabled, ok := feature["enabled"].(bool); ok {
			cfg.IcebergEnabled = cfg.IcebergEnabled || enabled
		}
		cfg.IcebergMaxCatalogs = configFeatureInt(feature, "maxCatalogs", cfg.IcebergMaxCatalogs)
		cfg.IcebergMaxNamespaces = configFeatureInt(feature, "maxNamespaces", cfg.IcebergMaxNamespaces)
		cfg.IcebergMaxTables = configFeatureInt(feature, "maxTables", cfg.IcebergMaxTables)
	}
	if feature, ok := features["s3Protocol"].(map[string]any); ok {
		if enabled, ok := feature["enabled"].(bool); ok {
			cfg.S3ProtocolEnabled = cfg.S3ProtocolEnabled && enabled
		}
	}
}

func configFeatureInt(values map[string]any, key string, fallback int) int {
	switch value := values[key].(type) {
	case float64:
		if value >= 0 && value == float64(int(value)) {
			return int(value)
		}
	case json.Number:
		if parsed, err := strconv.Atoi(value.String()); err == nil && parsed >= 0 {
			return parsed
		}
	case int:
		if value >= 0 {
			return value
		}
	}
	return fallback
}

func (s *Server) uploadBodyLimit() int64 {
	if s.config.TenantFileSizeLimit != nil && *s.config.TenantFileSizeLimit > 0 {
		return *s.config.TenantFileSizeLimit
	}
	if s.config.UploadFileSizeLimit > 0 {
		return s.config.UploadFileSizeLimit
	}
	return config.DefaultUploadFileSizeLimit
}

func (s *Server) standardUploadBodyLimit() int64 {
	limit := s.uploadBodyLimit()
	if standard := s.config.UploadFileSizeLimitStandard; standard > 0 && standard < limit {
		return standard
	}
	return limit
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

type metricValue struct {
	requestCount  uint64
	durationCount uint64
	seconds       float64
	durationBins  [12]uint64
}
type httpMetrics struct {
	mu     sync.Mutex
	values map[string]metricValue
}

const legacyHTTPMetricsConfigName = "http_requests"

type httpMetricDefinition struct {
	name       string
	metricType string
}

var httpMetricDefinitions = [...]httpMetricDefinition{
	{name: "storage_http_requests_total", metricType: "counter"},
	{name: "storage_http_request_duration_seconds", metricType: "histogram"},
}

var httpDurationBuckets = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

type httpMetricControls struct {
	mu      sync.RWMutex
	enabled map[string]bool
}

var processHTTPMetricControls = newHTTPMetricControls()

func newHTTPMetricControls() *httpMetricControls {
	enabled := make(map[string]bool, len(httpMetricDefinitions))
	for _, definition := range httpMetricDefinitions {
		enabled[definition.name] = true
	}
	return &httpMetricControls{enabled: enabled}
}

func (c *httpMetricControls) apply(settings map[string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, definition := range httpMetricDefinitions {
		if enabled, exists := settings[definition.name]; exists {
			c.enabled[definition.name] = enabled
		}
	}
}

func (c *httpMetricControls) snapshot() (countEnabled, durationEnabled bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.enabled[httpMetricDefinitions[0].name], c.enabled[httpMetricDefinitions[1].name]
}

func isHTTPMetricDefinition(name string) bool {
	for _, definition := range httpMetricDefinitions {
		if definition.name == name {
			return true
		}
	}
	return false
}

func newHTTPMetrics() *httpMetrics { return &httpMetrics{values: map[string]metricValue{}} }
func (m *httpMetrics) observe(method, route string, status int, elapsed time.Duration) {
	countEnabled, durationEnabled := processHTTPMetricControls.snapshot()
	if !countEnabled && !durationEnabled {
		return
	}
	method = metricsMethod(method)
	key := method + "\x00" + route + "\x00" + strconv.Itoa(status)
	m.mu.Lock()
	value := m.values[key]
	if countEnabled {
		value.requestCount++
	}
	if durationEnabled {
		value.durationCount++
		seconds := elapsed.Seconds()
		value.seconds += seconds
		for index, boundary := range httpDurationBuckets {
			if seconds <= boundary {
				value.durationBins[index]++
			}
		}
	}
	m.values[key] = value
	m.mu.Unlock()
}
func (m *httpMetrics) write(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	countEnabled, durationEnabled := processHTTPMetricControls.snapshot()
	m.mu.Lock()
	defer m.mu.Unlock()
	if countEnabled {
		_, _ = io.WriteString(w, "# HELP storage_http_requests_total HTTP requests handled by Storage\n# TYPE storage_http_requests_total counter\n")
	}
	if durationEnabled {
		_, _ = io.WriteString(w, "# HELP storage_http_request_duration_seconds HTTP request duration\n# TYPE storage_http_request_duration_seconds histogram\n")
	}
	for key, value := range m.values {
		parts := strings.Split(key, "\x00")
		labels := "method=\"" + parts[0] + "\",route=\"" + parts[1] + "\",status=\"" + parts[2] + "\""
		if countEnabled && value.requestCount > 0 {
			_, _ = io.WriteString(w, "storage_http_requests_total{"+labels+"} "+strconv.FormatUint(value.requestCount, 10)+"\n")
		}
		if durationEnabled && value.durationCount > 0 {
			for index, boundary := range httpDurationBuckets {
				_, _ = io.WriteString(w, "storage_http_request_duration_seconds_bucket{"+labels+",le=\""+strconv.FormatFloat(boundary, 'f', -1, 64)+"\"} "+strconv.FormatUint(value.durationBins[index], 10)+"\n")
			}
			_, _ = io.WriteString(w, "storage_http_request_duration_seconds_bucket{"+labels+",le=\"+Inf\"} "+strconv.FormatUint(value.durationCount, 10)+"\n")
			_, _ = io.WriteString(w, "storage_http_request_duration_seconds_sum{"+labels+"} "+strconv.FormatFloat(value.seconds, 'f', -1, 64)+"\nstorage_http_request_duration_seconds_count{"+labels+"} "+strconv.FormatUint(value.durationCount, 10)+"\n")
		}
	}
}
func metricsRoute(path string) string {
	return metricsRouteForTUS(path, config.DefaultTUSURLPath)
}

func metricsRouteForTUS(path, tusURLPath string) string {
	if _, ok := MatchTUSRoute(tusURLPath, path); ok {
		return "/upload/resumable"
	}
	switch {
	case strings.HasPrefix(path, "/object/"):
		return "/object"
	case strings.HasPrefix(path, "/bucket"):
		return "/bucket"
	case strings.HasPrefix(path, "/s3"):
		return "/s3"
	case strings.HasPrefix(path, "/render/image/"):
		return "/render/image"
	case strings.HasPrefix(path, "/cdn/"):
		return "/cdn"
	case strings.HasPrefix(path, "/vector/"):
		return "/vector"
	case strings.HasPrefix(path, "/iceberg/"):
		return "/iceberg"
	case path == "/status" || path == "/version" || path == "/health" || path == "/health/":
		return strings.TrimSuffix(path, "/")
	default:
		return "unknown"
	}
}

func metricsMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
		return method
	default:
		return "OTHER"
	}
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	r = withDatabaseRequestScope(r, s.config.TUSURLPath)
	switch r.URL.Path {
	case "/status":
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusOK)
			return
		}
	case "/version":
		if r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte(s.config.Version))
			return
		}
	case "/health", "/health/":
		if r.Method == http.MethodGet {
			healthy := s.service != nil && s.service.Database() != nil && s.service.Database().Ping(r.Context()) == nil
			s.writeJSON(w, http.StatusOK, map[string]any{"healthy": healthy})
			return
		}
	}
	if s.service == nil {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	if s.admin {
		s.handleAdmin(w, r)
		return
	}
	if route, ok := MatchTUSRoute(s.config.TUSURLPath, r.URL.Path); ok {
		s.handleTus(w, r, route)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/bucket") {
		s.handleBuckets(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/object/") {
		s.handleObjects(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/render/image/") && s.config.ImageTransformationEnabled {
		s.handleRender(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/cdn/") {
		s.handleCDNPurge(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/vector/") && s.vectors != nil {
		s.handleVector(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/iceberg/") && s.iceberg != nil {
		s.handleIceberg(w, r)
		return
	}
	if s.config.S3ProtocolEnabled && (r.URL.Path == "/s3" || strings.HasPrefix(r.URL.Path, "/s3/")) {
		s.handleS3(w, r)
		return
	}
	s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
}

// handleCDNPurge preserves Storage's public cache-invalidation contract. The
// local S3 and File adapters do not own an edge cache, so a verified object is
// a successful no-op; an external CDN worker can subscribe to this operation
// later without changing the HTTP behavior.
func (s *Server) handleCDNPurge(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	if s.config.CDNPurgeEndpointURL == "" {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"statusCode": "400", "error": "MissingParameter", "message": "Missing Required Parameter CDN_PURGE_ENDPOINT_URL is not set", "code": "MissingParameter"})
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/cdn/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Bucket and object key are required")
		return
	}
	_, body, _, _, err := s.service.GetObject(r.Context(), claims, parts[0], parts[1], false)
	if s.storageObjectReadError(w, r.Context(), parts[0], err) {
		return
	}
	_ = body.Close()
	purgeURL, err := url.Parse(s.config.CDNPurgeEndpointURL)
	if err != nil || purgeURL.Scheme == "" || purgeURL.Host == "" {
		s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Error purging cache")
		return
	}
	if !strings.HasSuffix(purgeURL.Path, "/") {
		purgeURL.Path += "/"
	}
	purgeURL.Path += "purge"
	purgeURL.RawQuery, purgeURL.Fragment = "", ""
	payload, _ := json.Marshal(map[string]any{"tenant": map[string]string{"ref": s.config.TenantID}, "bucketId": parts[0], "objectName": parts[1]})
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	purgeRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, purgeURL.String(), bytes.NewReader(payload))
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Error purging cache")
		return
	}
	purgeRequest.Header.Set("Content-Type", "application/json")
	if s.config.CDNPurgeEndpointKey != "" {
		purgeRequest.Header.Set("Authorization", "Bearer "+s.config.CDNPurgeEndpointKey)
	}
	purgeResponse, err := (&http.Client{}).Do(purgeRequest)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Error purging cache")
		return
	}
	_ = purgeResponse.Body.Close()
	if purgeResponse.StatusCode < http.StatusOK || purgeResponse.StatusCode >= http.StatusMultipleChoices {
		s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Error purging cache")
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]string{"message": "success"})
}

// s3Forwarded reconstructs what the S3 client signed when a gateway rewrote the request: the
// path prefix it stripped (X-Forwarded-Prefix, honoured only with REQUEST_ALLOW_X_FORWARDED_PATH,
// like the TUS upload location) and the client's host (the header named by
// S3_PROTOCOL_NON_CANONICAL_HOST_HEADER). Both are the settings upstream Storage uses for the
// same purpose. A request that arrives unchanged verifies as before.
func (s *Server) s3Forwarded(r *http.Request) s3auth.Forwarded {
	var forwarded s3auth.Forwarded
	if s.config.RequestAllowXForwardedPath {
		if prefix, err := normalizeForwardedPrefix(r.Header.Get("X-Forwarded-Prefix")); err == nil {
			forwarded.PathPrefix = prefix
		}
	}
	if name := s.config.S3ProtocolNonCanonicalHostHeader; name != "" {
		if host := strings.TrimSpace(r.Header.Get(name)); host != "" && !strings.ContainsAny(host, " \t\r\n/") {
			forwarded.Host = host
		}
	}
	return forwarded
}

func (s *Server) handleS3(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "multipart/form-data") {
		s.handleS3PresignedPost(w, r)
		return
	}
	sessionToken := s3ProtocolSessionToken(r)
	accessKey, secret, claims, found := s.resolveS3RequestCredentials(r.Context(), s3auth.AccessKey(r), sessionToken)
	if !found {
		s.writeS3Error(w, http.StatusForbidden, "AccessDenied", "Missing or invalid S3 Protocol credentials.", "")
		return
	}
	if err := s3auth.VerifyForwarded(r, accessKey, secret, s.s3Forwarded(r)); err != nil {
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", "")
		return
	}
	if sessionToken != "" {
		var err error
		claims, err = s.parseBearer("Bearer " + sessionToken)
		if err != nil {
			s.writeS3Error(w, http.StatusForbidden, "AccessDenied", "The S3 session token is not a valid tenant JWT.", "")
			return
		}
		r = r.WithContext(database.WithRequestJWT(r.Context(), sessionToken))
	}
	if strings.Contains(strings.ToLower(r.Header.Get("Content-Encoding")), "aws-chunked") {
		decoded, decodedLength, err := s3auth.DecodeAWSChunkedReader(r, secret)
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error(), "")
			return
		}
		r.Body = decoded
		r.ContentLength = decodedLength
		r.Header.Del("Content-Encoding")
		r.Header.Del("Content-Length")
		if decodedLength >= 0 {
			r.Header.Set("Content-Length", strconv.FormatInt(decodedLength, 10))
		}
	}
	rest := strings.TrimPrefix(r.URL.Path, "/s3")
	rest = strings.TrimPrefix(rest, "/")
	if rest == "" {
		if r.Method != http.MethodGet {
			s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", "")
			return
		}
		buckets, err := s.service.ListBuckets(r.Context(), claims)
		if err != nil {
			s.writeS3ServiceError(w, err, "")
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Buckets>"))
		for _, bucket := range buckets {
			_, _ = w.Write([]byte("<Bucket><Name>" + xmlEscape(bucket.Name) + "</Name><CreationDate>" + bucket.CreatedAt.UTC().Format(time.RFC3339) + "</CreationDate></Bucket>"))
		}
		_, _ = w.Write([]byte("</Buckets></ListAllMyBucketsResult>"))
		return
	}
	parts := strings.SplitN(rest, "/", 2)
	bucket := parts[0]
	key := ""
	if len(parts) == 2 {
		key = parts[1]
	}
	if key == "" {
		s.handleS3Bucket(w, r, claims, bucket)
		return
	}
	if s.iceberg != nil {
		physicalBucket, matched, err := s.iceberg.ResolveS3Bucket(r.Context(), bucket, key)
		if err != nil {
			s.writeS3Error(w, http.StatusInternalServerError, "InternalError", "Unable to resolve Iceberg table location.", key)
			return
		}
		if matched {
			// Iceberg table files are the physical implementation of the
			// service-role-only catalog API. A public anon key plus any tenant
			// JWT must never become a credential for reading or replacing them.
			if !claims.IsServiceRole() {
				s.writeS3Error(w, http.StatusForbidden, "AccessDenied", "Access denied.", key)
				return
			}
			s.handleIcebergS3(w, r, bucket, key, physicalBucket)
			return
		}
	}
	if r.URL.Query().Has("tagging") && r.Method == http.MethodGet {
		if _, _, _, _, err := s.service.GetObject(r.Context(), claims, bucket, key, false); err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Tagging><TagSet></TagSet></Tagging>"))
		return
	}
	if r.URL.Query().Has("uploads") && r.Method == http.MethodPost {
		upload, err := s.service.CreateMultipart(r.Context(), claims, bucket, key, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), s3UserMetadata(r))
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult><Bucket>" + xmlEscape(bucket) + "</Bucket><Key>" + xmlEscape(key) + "</Key><UploadId>" + upload.ID + "</UploadId></InitiateMultipartUploadResult>"))
		return
	}
	if uploadID := r.URL.Query().Get("uploadId"); uploadID != "" {
		s.handleS3Multipart(w, r, claims, bucket, key, uploadID)
		return
	}
	switch r.Method {
	case http.MethodPut:
		if source := r.Header.Get("x-amz-copy-source"); source != "" {
			source = strings.TrimPrefix(source, "/")
			if decoded, decodeErr := url.PathUnescape(source); decodeErr == nil {
				source = decoded
			} else {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Copy source is not valid URL encoding.", key)
				return
			}
			copyParts := strings.SplitN(source, "/", 2)
			if len(copyParts) != 2 {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid copy source.", key)
				return
			}
			copyMetadata := !strings.EqualFold(r.Header.Get("x-amz-metadata-directive"), "REPLACE")
			metadata := map[string]string{}
			if value := r.Header.Get("Cache-Control"); value != "" {
				metadata["cacheControl"] = value
			}
			if value := r.Header.Get("Content-Type"); value != "" {
				metadata["mimetype"] = value
			}
			userMetadata := stringMapAsAny(s3UserMetadata(r))
			conditions, conditionErr := copyConditionsFromRequest(r)
			if conditionErr != nil {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", conditionErr.Error(), key)
				return
			}
			object, err := s.service.CopyObjectWithConditionsAndUploadType(r.Context(), claims, copyParts[0], copyParts[1], bucket, key, copyMetadata, true, metadata, userMetadata, conditions, "s3")
			if err != nil {
				s.writeS3ServiceError(w, err, key)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><LastModified>" + object.UpdatedAt.UTC().Format(time.RFC3339) + "</LastModified><ETag>\"" + xmlEscape(objectETag(object)) + "\"</ETag></CopyObjectResult>"))
			return
		}
		userMetadata := stringMapAsAny(s3UserMetadata(r))
		key = storage.NormalizeS3DirectoryPlaceholder(key, r.ContentLength)
		object, err := s.service.UploadWithUserMetadata(r.Context(), claims, bucket, key, http.MaxBytesReader(w, r.Body, s.uploadBodyLimit()), r.ContentLength, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), true, userMetadata)
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.Header().Set("ETag", "\""+objectETag(object)+"\"")
		w.WriteHeader(http.StatusOK)
	case http.MethodGet, http.MethodHead:
		var (
			object      storage.Object
			body        io.ReadCloser
			size        int64
			sizeKnown   = true
			contentType string
			err         error
		)
		if r.Method == http.MethodHead {
			object, err = s.service.GetObjectMetadata(r.Context(), claims, bucket, key, false)
			if err == nil {
				size, sizeKnown = metadataInteger(object.Metadata["size"])
				contentType, _ = object.Metadata["mimetype"].(string)
			}
		} else {
			object, body, size, contentType, err = s.service.GetObject(r.Context(), claims, bucket, key, false)
		}
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		if body != nil {
			defer body.Close()
		}
		if versionID := requestVersionID(r); versionID != nil && object.Version != *versionID {
			s.writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", key)
			return
		}
		etag := objectETag(object)
		if r.Method == http.MethodHead {
			etag, _ = objectMetadataETag(object)
		}
		if etag != "" {
			w.Header().Set("ETag", "\""+etag+"\"")
		}
		if sizeKnown {
			w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		}
		w.Header().Set("Last-Modified", object.UpdatedAt.UTC().Format(http.TimeFormat))
		w.Header().Set("created-at", object.CreatedAt.UTC().Format(time.RFC3339Nano))
		if cacheControl, ok := object.Metadata["cacheControl"].(string); ok && cacheControl != "" {
			w.Header().Set("Cache-Control", cacheControl)
		}
		if expires, ok := object.Metadata["expires"].(string); ok && expires != "" {
			w.Header().Set("Expires", expires)
		}
		if value := r.URL.Query().Get("response-cache-control"); value != "" {
			w.Header().Set("Cache-Control", value)
		}
		if value := r.URL.Query().Get("response-content-disposition"); value != "" {
			w.Header().Set("Content-Disposition", value)
		}
		if value := r.URL.Query().Get("response-content-encoding"); value != "" {
			w.Header().Set("Content-Encoding", value)
		}
		if value := r.URL.Query().Get("response-content-language"); value != "" {
			w.Header().Set("Content-Language", value)
		}
		if value := r.URL.Query().Get("response-content-type"); value != "" {
			w.Header().Set("Content-Type", value)
		}
		if value := r.URL.Query().Get("response-expires"); value != "" {
			w.Header().Set("Expires", value)
		}
		userMetadata, missingMetadata := objectUserMetadata(object)
		for name, value := range userMetadata {
			w.Header().Set("x-amz-meta-"+name, value)
		}
		if missingMetadata > 0 {
			w.Header().Set("x-amz-missing-meta", strconv.Itoa(missingMetadata))
		}
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		if value := r.URL.Query().Get("response-content-type"); value != "" {
			w.Header().Set("Content-Type", value)
		}
		if etag != "" && r.Header.Get("If-None-Match") == "\""+etag+"\"" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if modified := r.Header.Get("If-Modified-Since"); modified != "" {
			if when, err := http.ParseTime(modified); err == nil && !object.UpdatedAt.After(when) {
				w.WriteHeader(http.StatusNotModified)
				return
			}
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		start, end, ranged, rangeErr := parseS3ByteRange(r.Header.Get("Range"), size)
		if rangeErr != nil {
			w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(size, 10))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		if ranged {
			_ = body.Close()
			_, rangeBody, rangeSize, totalSize, _, rangeReadErr := s.service.GetObjectRange(r.Context(), claims, bucket, key, false, start, end)
			if rangeReadErr != nil {
				s.writeS3ServiceError(w, rangeReadErr, key)
				return
			}
			defer rangeBody.Close()
			w.Header().Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10)+"/"+strconv.FormatInt(totalSize, 10))
			w.Header().Set("Content-Length", strconv.FormatInt(rangeSize, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.Copy(w, rangeBody)
			return
		}
		_, _ = io.Copy(w, body)
	case http.MethodDelete:
		if err := s.service.DeleteObject(r.Context(), claims, bucket, key); err != nil && !errors.Is(err, storage.ErrNotFound) {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
	}
}

func (s *Server) resolveS3RequestCredentials(ctx context.Context, requested, sessionToken string) (string, string, auth.Claims, bool) {
	if sessionToken == "" {
		return s.resolveS3ProtocolCredentials(ctx, requested)
	}
	tenantID := strings.TrimSpace(s.config.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}
	if s.config.AnonKey == "" {
		return "", "", auth.Claims{}, false
	}
	return tenantID, s.config.AnonKey, auth.Claims{}, true
}

func s3ProtocolSessionToken(r *http.Request) string {
	if token := strings.TrimSpace(r.Header.Get("X-Amz-Security-Token")); token != "" {
		return token
	}
	return strings.TrimSpace(r.URL.Query().Get("X-Amz-Security-Token"))
}

func (s *Server) resolveS3ProtocolCredentials(ctx context.Context, requested string) (string, string, auth.Claims, bool) {
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	staticAccessKey := s.config.S3ProtocolAccessKeyID
	staticSecret := s.config.S3ProtocolAccessKeySecret
	staticConfigured := staticAccessKey != "" && staticSecret != ""
	if !s.config.MultiTenant && staticConfigured && (requested == "" || requested == staticAccessKey) {
		return staticAccessKey, staticSecret, claims, true
	}
	if requested == "" || s.control == nil || s.control.Database() == nil {
		return "", "", auth.Claims{}, false
	}

	var encryptedSecret string
	var rawClaims []byte
	err := s.control.Database().Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "select secret_key,claims from public.tenants_s3_credentials where access_key=$1 and tenant_id=$2", requested, s.config.TenantID).Scan(&encryptedSecret, &rawClaims)
	})
	if err != nil || encryptedSecret == "" {
		return "", "", auth.Claims{}, false
	}
	secret, err := auth.DecryptOpenSSL(encryptedSecret, s.config.EncryptionKey)
	if err != nil || secret == "" {
		return "", "", auth.Claims{}, false
	}
	values := map[string]any{}
	if err := json.Unmarshal(rawClaims, &values); err != nil {
		return "", "", auth.Claims{}, false
	}
	role, _ := values["role"].(string)
	if role == "" {
		role = "anon"
	}
	sub, _ := values["sub"].(string)
	return requested, secret, auth.Claims{Role: role, Sub: sub, Raw: values}, true
}

func (s *Server) handleS3PresignedPost(w http.ResponseWriter, r *http.Request) {
	// ParseMultipartForm's argument limits only in-memory buffering; without a
	// MaxBytesReader an unauthenticated request can spill an unbounded body to
	// the host temporary directory before its policy is checked.
	const formOverhead = int64(1 << 20)
	maxBody := s.uploadBodyLimit()
	if maxBody > int64(^uint64(0)>>1)-formOverhead {
		maxBody = int64(^uint64(0)>>1) - formOverhead
	}
	maxBody += formOverhead
	if r.ContentLength > maxBody {
		s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", "")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	if err := r.ParseMultipartForm(64 << 20); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", "")
			return
		}
		s.writeS3Error(w, http.StatusBadRequest, "MalformedPOSTRequest", "The body of your POST request is not well-formed multipart/form-data.", "")
		return
	}
	defer r.MultipartForm.RemoveAll()
	fields, ok := s3PostPolicyFields(r.MultipartForm.Value)
	if !ok {
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", "")
		return
	}
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/s3"), "/")
	if rest == "" || strings.Contains(rest, "/") {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "bucket is required in the request URL.", "")
		return
	}
	bucket := rest
	if submitted := fields["bucket"]; submitted != "" && submitted != bucket {
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", "")
		return
	}
	// The bucket used by the handler comes from the URL. Inject that exact
	// value so a policy cannot authorize a form-only bucket while uploading to
	// a different route bucket.
	fields["bucket"] = bucket
	key := fields["key"]
	if key == "" {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "key is required.", "")
		return
	}
	files := r.MultipartForm.File["file"]
	if len(files) != 1 {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "file is required.", key)
		return
	}

	credential := fields["x-amz-credential"]
	policy := fields["policy"]
	signature := fields["x-amz-signature"]
	requestedAccessKey := strings.SplitN(credential, "/", 2)[0]
	sessionToken := fields["x-amz-security-token"]
	accessKey, secret, claims, found := s.resolveS3RequestCredentials(r.Context(), requestedAccessKey, sessionToken)
	if !found {
		s.writeS3Error(w, http.StatusForbidden, "AccessDenied", "Missing or invalid S3 Protocol credentials.", "")
		return
	}
	if err := s3auth.VerifyPostPolicyFields(policy, credential, signature, accessKey, secret, fields, files[0].Size, time.Now().UTC()); err != nil {
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", "")
		return
	}
	if sessionToken != "" {
		var err error
		claims, err = s.parseBearer("Bearer " + sessionToken)
		if err != nil {
			s.writeS3Error(w, http.StatusForbidden, "AccessDenied", "The S3 session token is not a valid tenant JWT.", "")
			return
		}
		r = r.WithContext(database.WithRequestJWT(r.Context(), sessionToken))
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "file is required.", key)
		return
	}
	defer file.Close()
	metadata := map[string]string{}
	for name, value := range fields {
		if strings.HasPrefix(name, "x-amz-meta-") {
			metadata[strings.TrimPrefix(name, "x-amz-meta-")] = value
		}
	}
	contentType := fields["content-type"]
	if contentType == "" {
		contentType = header.Header.Get("Content-Type")
	}
	object, err := s.service.UploadWithUserMetadata(r.Context(), claims, bucket, key, file, header.Size, contentType, fields["cache-control"], true, stringMapAsAny(metadata))
	if err != nil {
		s.writeS3ServiceError(w, err, key)
		return
	}
	_ = object
	w.WriteHeader(http.StatusOK)
}
func s3PostPolicyFields(values map[string][]string) (map[string]string, bool) {
	fields := make(map[string]string, len(values)+1)
	for name, entries := range values {
		name = strings.ToLower(strings.TrimSpace(name))
		if name == "" || strings.ContainsAny(name, "\r\n:") || len(entries) != 1 {
			return nil, false
		}
		if _, duplicate := fields[name]; duplicate {
			return nil, false
		}
		fields[name] = entries[0]
	}
	return fields, true
}

func (s *Server) handleS3Multipart(w http.ResponseWriter, r *http.Request, claims auth.Claims, bucket, key, uploadID string) {
	if r.Method == http.MethodPut {
		number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
		if err != nil || number < 1 {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidPart", "Invalid part number", key)
			return
		}
		var source io.Reader = http.MaxBytesReader(w, r.Body, s.uploadBodyLimit())
		partSize := r.ContentLength
		if decoded := strings.TrimSpace(r.Header.Get("x-amz-decoded-content-length")); decoded != "" {
			value, parseErr := strconv.ParseInt(decoded, 10, 64)
			if parseErr != nil || value < 0 {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid decoded content length.", key)
				return
			}
			partSize = value
		}
		var closeSource io.Closer
		if copySource := strings.TrimPrefix(r.Header.Get("x-amz-copy-source"), "/"); copySource != "" {
			copyParts := strings.SplitN(copySource, "/", 2)
			if len(copyParts) != 2 {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid copy source.", key)
				return
			}
			if rangeHeader := strings.TrimPrefix(r.Header.Get("x-amz-copy-source-range"), "bytes="); rangeHeader != "" {
				pieces := strings.SplitN(rangeHeader, "-", 2)
				if len(pieces) != 2 {
					s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid copy source range.", key)
					return
				}
				start, startErr := strconv.ParseInt(pieces[0], 10, 64)
				end, endErr := strconv.ParseInt(pieces[1], 10, 64)
				if startErr != nil || endErr != nil || start < 0 || end < start {
					s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Invalid copy source range.", key)
					return
				}
				_, body, rangeSize, _, _, getErr := s.service.GetObjectRange(r.Context(), claims, copyParts[0], copyParts[1], false, start, end)
				if getErr != nil {
					s.writeS3ServiceError(w, getErr, key)
					return
				}
				source, closeSource, partSize = body, body, rangeSize
			} else {
				_, body, size, _, getErr := s.service.GetObject(r.Context(), claims, copyParts[0], copyParts[1], false)
				if getErr != nil {
					s.writeS3ServiceError(w, getErr, key)
					return
				}
				source, closeSource, partSize = body, body, size
			}
		}
		if closeSource != nil {
			defer closeSource.Close()
		}
		var part storage.MultipartPart
		if partSize >= 0 {
			part, err = s.service.PutMultipartPartSizedForObject(r.Context(), claims, uploadID, bucket, key, number, source, partSize)
		} else {
			part, err = s.service.PutMultipartPartForObject(r.Context(), claims, uploadID, bucket, key, number, source)
		}
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		if r.Header.Get("x-amz-copy-source") != "" {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyPartResult><ETag>\"" + part.ETag + "\"</ETag></CopyPartResult>"))
		} else {
			w.Header().Set("ETag", "\""+part.ETag+"\"")
			w.WriteHeader(http.StatusOK)
		}
		return
	}
	if r.Method == http.MethodGet {
		marker, maxParts, err := parseS3ListPartsParameters(r.URL.Query())
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
			return
		}
		page, err := s.service.ListMultipartPartsPageForObject(r.Context(), claims, uploadID, bucket, key, marker, maxParts)
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		s.writeS3XML(w, http.StatusOK, newS3ListPartsResult(bucket, key, uploadID, marker, maxParts, page))
		return
	}
	if r.Method == http.MethodPost {
		parts, err := decodeS3CompleteMultipartParts(http.MaxBytesReader(w, r.Body, maxIcebergS3CompleteBody))
		if err != nil {
			if isRequestBodyTooLarge(err) {
				s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "The multipart completion document exceeds the maximum allowed size.", key)
				return
			}
			if errors.Is(err, storage.ErrInvalidPartOrder) {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order. Parts must be ordered by part number.", key)
				return
			}
			s.writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error(), key)
			return
		}
		object, err := s.service.CompleteMultipartWithParts(r.Context(), claims, uploadID, bucket, key, parts)
		if err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult><Location>/" + xmlEscape(bucket) + "/" + xmlEscape(key) + "</Location><Bucket>" + xmlEscape(bucket) + "</Bucket><Key>" + xmlEscape(key) + "</Key><ETag>\"" + xmlEscape(objectETag(object)) + "\"</ETag></CompleteMultipartUploadResult>"))
		return
	}
	if r.Method == http.MethodDelete {
		if err := s.service.AbortMultipartForObject(r.Context(), claims, uploadID, bucket, key); err != nil {
			s.writeS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
}

func decodeS3CompleteMultipartParts(body io.Reader) ([]storage.MultipartPart, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, fmt.Errorf("The XML you provided was not well-formed: %w", err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	decoded, err := decodeIcebergCompleteParts(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	parts := make([]storage.MultipartPart, 0, len(decoded))
	last := 0
	for _, part := range decoded {
		etag := strings.TrimSpace(strings.Trim(part.ETag, "\""))
		if part.Number < 1 || part.Number > 10000 || etag == "" {
			return nil, errors.New("The XML part list must contain strictly increasing part numbers and ETags.")
		}
		if part.Number <= last {
			return nil, fmt.Errorf("%w: partNumber %d follows partNumber %d", storage.ErrInvalidPartOrder, part.Number, last)
		}
		last = part.Number
		parts = append(parts, storage.MultipartPart{Number: part.Number, ETag: etag})
	}
	return parts, nil
}

func (s *Server) handleS3Bucket(w http.ResponseWriter, r *http.Request, claims auth.Claims, bucket string) {
	switch r.Method {
	case http.MethodPost:
		if !r.URL.Query().Has("delete") {
			s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", bucket)
			return
		}
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", bucket)
			return
		}
		if code, message := validateS3ContentMD5(r.Header.Get("Content-MD5"), raw); code != "" {
			s.writeS3Error(w, http.StatusBadRequest, code, message, bucket)
			return
		}
		request, err := parseS3DeleteRequest(bytes.NewReader(raw))
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed.", bucket)
			return
		}
		if limit, enabled := s.deleteObjectsLimit(); enabled && len(request.Objects) > limit {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "Maximum number of objects exceeded", bucket)
			return
		}
		keys := make([]string, 0, len(request.Objects))
		for _, item := range request.Objects {
			keys = append(keys, item.Key)
		}
		deletedObjects, deleteErr := s.service.DeleteObjects(r.Context(), claims, bucket, keys)
		if deleteErr != nil {
			var committedErr *storage.BulkDeleteCommittedError
			if errors.As(deleteErr, &committedErr) {
				s.writeS3Error(w, http.StatusInternalServerError, "InternalError", "Object metadata was deleted, but asynchronous cleanup could not be completed", bucket)
				return
			}
			s.writeS3BucketServiceError(w, deleteErr, bucket)
			return
		}
		deletedNames := make(map[string]struct{}, len(deletedObjects))
		for _, object := range deletedObjects {
			deletedNames[object.Name] = struct{}{}
		}
		unresolved := make([]string, 0, len(keys))
		for _, key := range keys {
			if _, deleted := deletedNames[key]; !deleted {
				unresolved = append(unresolved, key)
			}
		}
		remaining, lookupErr := s.service.ExistingObjectNamesSuper(r.Context(), bucket, unresolved)
		if lookupErr != nil {
			s.writeS3BucketServiceError(w, lookupErr, bucket)
			return
		}
		if len(deletedObjects) == 0 && len(remaining) == 0 {
			exists, existsErr := s.service.BucketExistsSuper(r.Context(), bucket)
			if existsErr != nil {
				s.writeS3BucketServiceError(w, existsErr, bucket)
				return
			}
			if !exists {
				s.writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", bucket)
				return
			}
		}
		var result bytes.Buffer
		result.WriteString("<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">")
		for _, item := range request.Objects {
			if _, denied := remaining[item.Key]; denied {
				result.WriteString("<Error><Key>" + xmlEscape(item.Key) + "</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>")
			} else if !request.Quiet {
				result.WriteString("<Deleted><Key>" + xmlEscape(item.Key) + "</Key></Deleted>")
			}
		}
		result.WriteString("</DeleteResult>")
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(result.Bytes())
	case http.MethodPut:
		if err := s.service.CreateBucket(r.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
			s.writeS3BucketServiceError(w, err, bucket)
			return
		}
		w.Header().Set("Location", "/"+bucket)
		w.WriteHeader(http.StatusOK)
	case http.MethodHead:
		if _, err := s.service.GetBucket(r.Context(), claims, bucket); err != nil {
			s.writeS3BucketServiceError(w, err, bucket)
			return
		}
		w.Header().Set("x-amz-bucket-region", s.config.StorageS3Region)
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		if err := s.service.DeleteBucket(r.Context(), claims, bucket); err != nil {
			s.writeS3BucketServiceError(w, err, bucket)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case http.MethodGet:
		if r.URL.Query().Has("versioning") {
			if _, err := s.service.GetBucket(r.Context(), claims, bucket); err != nil {
				s.writeS3BucketServiceError(w, err, bucket)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Suspended</Status><MfaDelete>Disabled</MfaDelete></VersioningConfiguration>"))
			return
		}
		if r.URL.Query().Has("location") {
			if _, err := s.service.GetBucket(r.Context(), claims, bucket); err != nil {
				s.writeS3BucketServiceError(w, err, bucket)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">" + xmlEscape(s.config.StorageS3Region) + "</LocationConstraint>"))
			return
		}
		if r.URL.Query().Has("uploads") {
			encodingType := r.URL.Query().Get("encoding-type")
			if encodingType != "" && encodingType != "url" {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Invalid Encoding Method specified in Request", bucket)
				return
			}
			maxUploads := 1000
			if raw := r.URL.Query().Get("max-uploads"); raw != "" {
				value, parseErr := strconv.Atoi(raw)
				if parseErr != nil || value < 0 || value > 1000 {
					s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Argument max-uploads must be an integer between 0 and 1000", bucket)
					return
				}
				maxUploads = value
			}
			prefix := r.URL.Query().Get("prefix")
			delimiter := r.URL.Query().Get("delimiter")
			keyMarker := r.URL.Query().Get("key-marker")
			uploadIDMarker := r.URL.Query().Get("upload-id-marker")
			page, err := s.service.ListMultipartUploadsPage(r.Context(), claims, bucket, prefix, delimiter, keyMarker, uploadIDMarker, maxUploads)
			if err != nil {
				s.writeS3BucketServiceError(w, err, bucket)
				return
			}
			encodeValue := func(value string) string {
				if encodingType == "url" {
					return s3URLEncode(value)
				}
				return value
			}
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>" + xmlEscape(bucket) + "</Bucket>"))
			_, _ = w.Write([]byte("<KeyMarker>" + xmlEscape(encodeValue(keyMarker)) + "</KeyMarker><UploadIdMarker>" + xmlEscape(uploadIDMarker) + "</UploadIdMarker>"))
			if page.IsTruncated && page.NextKeyMarker != "" {
				_, _ = w.Write([]byte("<NextKeyMarker>" + xmlEscape(encodeValue(page.NextKeyMarker)) + "</NextKeyMarker><NextUploadIdMarker>" + xmlEscape(page.NextUploadIDMarker) + "</NextUploadIdMarker>"))
			}
			if delimiter != "" {
				_, _ = w.Write([]byte("<Delimiter>" + xmlEscape(encodeValue(delimiter)) + "</Delimiter>"))
			}
			_, _ = w.Write([]byte("<Prefix>" + xmlEscape(encodeValue(prefix)) + "</Prefix>"))
			if encodingType != "" {
				_, _ = w.Write([]byte("<EncodingType>" + encodingType + "</EncodingType>"))
			}
			_, _ = w.Write([]byte("<MaxUploads>" + strconv.Itoa(maxUploads) + "</MaxUploads><IsTruncated>" + strconv.FormatBool(page.IsTruncated) + "</IsTruncated>"))
			for _, entry := range page.Entries {
				if entry.IsPrefix {
					continue
				}
				_, _ = w.Write([]byte("<Upload><Key>" + xmlEscape(encodeValue(entry.Key)) + "</Key><UploadId>" + xmlEscape(entry.UploadID) + "</UploadId><StorageClass>STANDARD</StorageClass><Initiated>" + entry.CreatedAt.UTC().Format(time.RFC3339Nano) + "</Initiated></Upload>"))
			}
			for _, entry := range page.Entries {
				if !entry.IsPrefix {
					continue
				}
				_, _ = w.Write([]byte("<CommonPrefixes><Prefix>" + xmlEscape(encodeValue(entry.Key)) + "</Prefix></CommonPrefixes>"))
			}
			_, _ = w.Write([]byte("</ListMultipartUploadsResult>"))
			return
		}
		isV2 := r.URL.Query().Get("list-type") == "2"
		prefix := r.URL.Query().Get("prefix")
		delimiter := r.URL.Query().Get("delimiter")
		encodingType := r.URL.Query().Get("encoding-type")
		if encodingType != "" && encodingType != "url" {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Invalid Encoding Method specified in Request", bucket)
			return
		}
		maxKeys := 1000
		if raw := r.URL.Query().Get("max-keys"); raw != "" {
			value, parseErr := strconv.Atoi(raw)
			if parseErr != nil || value < 0 {
				s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "Argument max-keys must be an integer between 0 and 1000", bucket)
				return
			}
			if value < maxKeys {
				maxKeys = value
			}
		}
		after := ""
		continuationToken := ""
		if isV2 {
			continuationToken = r.URL.Query().Get("continuation-token")
			if continuationToken != "" {
				var decodeErr error
				after, decodeErr = decodeS3ContinuationToken(continuationToken)
				if decodeErr != nil {
					s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "The continuation token provided is incorrect", bucket)
					return
				}
			} else {
				after = r.URL.Query().Get("start-after")
			}
		} else {
			after = r.URL.Query().Get("marker")
		}
		entries, truncated, err := s.service.ListS3ObjectsPage(r.Context(), claims, bucket, prefix, delimiter, after, maxKeys)
		if err != nil {
			s.writeS3BucketServiceError(w, err, bucket)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>" + xmlEscape(bucket) + "</Name>"))
		encodeValue := func(value string) string {
			if encodingType == "url" {
				return s3URLEncode(value)
			}
			return value
		}
		_, _ = w.Write([]byte("<Prefix>" + xmlEscape(encodeValue(prefix)) + "</Prefix>"))
		if delimiter != "" {
			_, _ = w.Write([]byte("<Delimiter>" + xmlEscape(encodeValue(delimiter)) + "</Delimiter>"))
		}
		if encodingType != "" {
			_, _ = w.Write([]byte("<EncodingType>" + encodingType + "</EncodingType>"))
		}
		if isV2 {
			_, _ = w.Write([]byte("<KeyCount>" + strconv.Itoa(len(entries)) + "</KeyCount>"))
			if continuationToken != "" {
				_, _ = w.Write([]byte("<ContinuationToken>" + xmlEscape(continuationToken) + "</ContinuationToken>"))
			} else if startAfter := r.URL.Query().Get("start-after"); startAfter != "" {
				_, _ = w.Write([]byte("<StartAfter>" + xmlEscape(encodeValue(startAfter)) + "</StartAfter>"))
			}
		} else if marker := r.URL.Query().Get("marker"); marker != "" {
			_, _ = w.Write([]byte("<Marker>" + xmlEscape(encodeValue(marker)) + "</Marker>"))
		}
		_, _ = w.Write([]byte("<MaxKeys>" + strconv.Itoa(maxKeys) + "</MaxKeys><IsTruncated>" + strconv.FormatBool(truncated) + "</IsTruncated>"))
		for _, entry := range entries {
			if entry.IsPrefix {
				_, _ = w.Write([]byte("<CommonPrefixes><Prefix>" + xmlEscape(encodeValue(entry.Key)) + "</Prefix></CommonPrefixes>"))
				continue
			}
			object := entry.Object
			_, _ = w.Write([]byte("<Contents><Key>" + xmlEscape(encodeValue(object.Name)) + "</Key><LastModified>" + object.UpdatedAt.UTC().Format(time.RFC3339) + "</LastModified><ETag>\"" + xmlEscape(objectETag(*object)) + "\"</ETag><Size>" + strconv.FormatInt(metadataSize(*object), 10) + "</Size><StorageClass>STANDARD</StorageClass></Contents>"))
		}
		if truncated && len(entries) > 0 {
			nextKey := entries[len(entries)-1].Key
			if isV2 {
				_, _ = w.Write([]byte("<NextContinuationToken>" + encodeS3ContinuationToken(nextKey) + "</NextContinuationToken>"))
			} else if delimiter != "" {
				_, _ = w.Write([]byte("<NextMarker>" + xmlEscape(encodeValue(nextKey)) + "</NextMarker>"))
			}
		}
		_, _ = w.Write([]byte("</ListBucketResult>"))
	default:
		s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", bucket)
	}
}

func metadataSize(object storage.Object) int64 {
	value, ok := object.Metadata["size"].(float64)
	if !ok {
		return 0
	}
	return int64(value)
}
func objectUserMetadata(object storage.Object) (map[string]string, int) {
	result := map[string]string{}
	missing := 0
	for name, value := range object.UserMetadata {
		text, ok := value.(string)
		if !ok || text == "" || !validS3MetadataHeader(name, text) {
			missing++
			continue
		}
		result[strings.ToLower(name)] = text
	}
	return result, missing
}

func validS3MetadataHeader(name, value string) bool {
	if name == "" || len(name) > 8192 || len(value) > 8192 {
		return false
	}
	for i := 0; i < len(name); i++ {
		current := name[i]
		if !(current >= 'a' && current <= 'z' || current >= 'A' && current <= 'Z' || current >= '0' && current <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", rune(current))) {
			return false
		}
	}
	for i := 0; i < len(value); i++ {
		current := value[i]
		if current > 0x7f || current != '\t' && (current < 0x20 || current == 0x7f) {
			return false
		}
	}
	return true
}
func s3UserMetadata(r *http.Request) map[string]string {
	result := map[string]string{}
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-meta-") && len(values) > 0 {
			result[strings.TrimPrefix(lower, "x-amz-meta-")] = values[0]
		}
	}
	return result
}

func stringMapAsAny(values map[string]string) map[string]any {
	if len(values) == 0 {
		return nil
	}
	result := make(map[string]any, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

type s3DeleteRequest struct {
	XMLName xml.Name         `xml:"Delete"`
	Objects []s3DeleteObject `xml:"Object"`
	Quiet   bool             `xml:"Quiet"`
}

type s3DeleteObject struct {
	Key string `xml:"Key"`
}

func parseS3DeleteRequest(reader io.Reader) (s3DeleteRequest, error) {
	decoder := xml.NewDecoder(reader)
	var request s3DeleteRequest
	if err := decoder.Decode(&request); err != nil {
		return s3DeleteRequest{}, err
	}
	if request.XMLName.Local != "Delete" || len(request.Objects) == 0 {
		return s3DeleteRequest{}, errors.New("Delete must contain at least one Object")
	}
	for _, object := range request.Objects {
		if object.Key == "" {
			return s3DeleteRequest{}, errors.New("Object.Key is required")
		}
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return s3DeleteRequest{}, errors.New("multiple XML documents")
		}
		return s3DeleteRequest{}, err
	}
	return request, nil
}

func validateS3ContentMD5(value string, body []byte) (code, message string) {
	if value == "" {
		return "", ""
	}
	decoded, err := base64.StdEncoding.DecodeString(value)
	if err != nil || len(decoded) != md5.Size {
		return "InvalidDigest", "The Content-MD5 you specified is not valid."
	}
	sum := md5.Sum(body)
	if !bytes.Equal(decoded, sum[:]) {
		return "BadDigest", "The Content-MD5 you specified did not match what we received."
	}
	return "", ""
}

func encodeS3ContinuationToken(key string) string {
	return base64.StdEncoding.EncodeToString([]byte("l:" + key))
}

func decodeS3ContinuationToken(token string) (string, error) {
	decoded, err := base64.StdEncoding.Strict().DecodeString(token)
	if err != nil || len(decoded) <= 2 || !bytes.HasPrefix(decoded, []byte("l:")) || bytes.ContainsAny(decoded, "\x00\n\r") {
		return "", errors.New("invalid continuation token")
	}
	return string(decoded[2:]), nil
}

func s3URLEncode(value string) string {
	const hex = "0123456789ABCDEF"
	var encoded strings.Builder
	for _, current := range []byte(value) {
		if current >= 'A' && current <= 'Z' || current >= 'a' && current <= 'z' || current >= '0' && current <= '9' || current == '-' || current == '_' || current == '.' || current == '~' {
			encoded.WriteByte(current)
			continue
		}
		encoded.WriteByte('%')
		encoded.WriteByte(hex[current>>4])
		encoded.WriteByte(hex[current&15])
	}
	return encoded.String()
}

func objectETag(object storage.Object) string {
	if value, ok := objectMetadataETag(object); ok {
		return value
	}
	return object.Version
}

func objectMetadataETag(object storage.Object) (string, bool) {
	if value, ok := object.Metadata["eTag"].(string); ok && value != "" {
		return strings.Trim(value, "\""), true
	}
	return "", false
}

func responseETag(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	return `"` + strings.Trim(value, `"`) + `"`
}

// requestETagMatches accepts both the unquoted ETags returned by the native
// REST API and the quoted form commonly sent by HTTP/S3 clients.
func requestETagMatches(value, etag string) bool {
	etag = strings.TrimSpace(strings.Trim(etag, "\""))
	if value == "" || etag == "" {
		return false
	}
	for _, candidate := range strings.Split(value, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" {
			return true
		}
		if strings.HasPrefix(candidate, "W/") {
			candidate = strings.TrimSpace(strings.TrimPrefix(candidate, "W/"))
		}
		if strings.Trim(candidate, "\"") == etag {
			return true
		}
	}
	return false
}

func copyConditionsFromRequest(r *http.Request) (storage.CopyConditions, error) {
	conditions := storage.CopyConditions{
		IfMatch:     r.Header.Get("x-amz-copy-source-if-match"),
		IfNoneMatch: r.Header.Get("x-amz-copy-source-if-none-match"),
	}
	for header, target := range map[string]**time.Time{
		"x-amz-copy-source-if-modified-since":   &conditions.IfModifiedSince,
		"x-amz-copy-source-if-unmodified-since": &conditions.IfUnmodifiedSince,
	} {
		value := r.Header.Get(header)
		if value == "" {
			continue
		}
		parsed, err := http.ParseTime(value)
		if err != nil {
			return storage.CopyConditions{}, fmt.Errorf("invalid %s header", header)
		}
		*target = &parsed
	}
	return conditions, nil
}

func xmlEscape(value string) string {
	value = strings.ReplaceAll(value, "&", "&amp;")
	value = strings.ReplaceAll(value, "<", "&lt;")
	value = strings.ReplaceAll(value, ">", "&gt;")
	value = strings.ReplaceAll(value, "\"", "&quot;")
	return strings.ReplaceAll(value, "'", "&apos;")
}
func (s *Server) writeS3Error(w http.ResponseWriter, status int, code, message, resource string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = w.Write([]byte("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>" + xmlEscape(code) + "</Code><Message>" + xmlEscape(message) + "</Message><Resource>" + xmlEscape(resource) + "</Resource></Error>"))
}
func (s *Server) writeS3ServiceError(w http.ResponseWriter, err error, resource string) {
	switch {
	case errors.Is(err, s3auth.ErrInvalidSignature):
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", resource)
	case isRequestBodyTooLarge(err):
		s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", resource)
	case errors.Is(err, storage.ErrNotFound):
		s.writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", resource)
	case errors.Is(err, storage.ErrExists):
		s.writeS3Error(w, http.StatusConflict, "BucketAlreadyExists", "The requested bucket name is not available.", resource)
	case errors.Is(err, storage.ErrNotEmpty):
		s.writeS3Error(w, http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty", resource)
	case errors.Is(err, storage.ErrSize):
		s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", resource)
	case errors.Is(err, storage.ErrPreconditionFailed):
		s.writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold", resource)
	default:
		if message, denied := storage.AccessDenied(err); denied {
			s.writeS3Error(w, http.StatusForbidden, "AccessDenied", message, resource)
			return
		}
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error(), resource)
	}
}

func (s *Server) writeS3BucketServiceError(w http.ResponseWriter, err error, bucket string) {
	if errors.Is(err, storage.ErrNotFound) {
		s.writeS3Error(w, http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist", bucket)
		return
	}
	s.writeS3ServiceError(w, err, bucket)
}

func (s *Server) handleTus(w http.ResponseWriter, r *http.Request, route TUSRoute) {
	w.Header().Set("Tus-Resumable", "1.0.0")
	if r.Method == http.MethodOptions {
		writeTUSOptionsHeaders(w.Header(), s.uploadBodyLimit())
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Header.Get("Tus-Resumable") != "1.0.0" {
		http.Error(w, "unsupported or missing Tus-Resumable version", http.StatusPreconditionFailed)
		return
	}
	id := route.UploadID
	signed := route.Signed
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	if !signed {
		var ok bool
		claims, ok = s.claims(w, r)
		if !ok {
			return
		}
	}
	if signed && id != "" {
		upload, err := s.service.GetResumable(r.Context(), claims, id)
		if s.tusError(w, err) {
			return
		}
		signedClaims, verifyErr := s.verifyObjectTokenClaims(r.Context(), r.Header.Get("x-signature"), upload.Bucket+"/"+upload.Name, "upload")
		if verifyErr != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidSignature", "invalid signed URL token")
			return
		}
		claims = uploadClaimsFromObjectToken(signedClaims)
	}
	if r.Method == http.MethodPost && id == "" {
		// Validate proxy-derived Location inputs before creating durable state.
		if _, err := BuildTUSLocation(s.config, r, "00000000-0000-0000-0000-000000000000", signed); err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
			return
		}
		if _, err := s.service.CleanupExpiredResumables(r.Context(), 32); err != nil {
			http.Error(w, "failed to clean expired uploads", http.StatusInternalServerError)
			return
		}
		length, err := strconv.ParseInt(r.Header.Get("Upload-Length"), 10, 64)
		if err != nil || length < 0 {
			http.Error(w, "Upload-Length is required", http.StatusBadRequest)
			return
		}
		metadata, err := parseTusMetadata(r.Header.Get("Upload-Metadata"))
		if err != nil || metadata["bucketName"] == "" || metadata["objectName"] == "" {
			http.Error(w, "bucketName and objectName metadata are required", http.StatusBadRequest)
			return
		}
		upsert := r.Header.Get("x-upsert") == "true"
		if signed {
			signedClaims, verifyErr := s.verifyObjectTokenClaims(r.Context(), r.Header.Get("x-signature"), metadata["bucketName"]+"/"+metadata["objectName"], "upload")
			if verifyErr != nil {
				s.writeError(w, http.StatusBadRequest, "400", "InvalidSignature", "invalid signed URL token")
				return
			}
			claims = uploadClaimsFromObjectToken(signedClaims)
			upsert = signedClaims.Upsert
		}
		contentType := metadata["contentType"]
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		// A regular TUS creation request has an empty body. Passing that empty
		// reader to the storage service would incorrectly exercise the
		// creation-with-upload path and ask S3 to upload/delete a zero-byte
		// staging object before returning Location. Apart from the needless
		// round trip, some S3-compatible providers keep an unknown-sized empty
		// upload open until the request is cancelled. Preserve a non-nil reader
		// only when the client actually supplied (or streamed) an initial chunk.
		var initial io.Reader
		if r.ContentLength != 0 {
			initial = storage.SizedBody(http.MaxBytesReader(w, r.Body, s.uploadBodyLimit()), r.ContentLength)
		}
		upload, err := s.service.CreateResumableStreamWithUserMetadata(
			r.Context(), claims, metadata["bucketName"], metadata["objectName"], length,
			contentType, normalizeTusCacheControl(metadata["cacheControl"]), upsert,
			parseTusUserMetadata(metadata), initial,
		)
		if errors.Is(err, storage.ErrNotFound) {
			http.Error(w, "Bucket not found", http.StatusNotFound)
			return
		}
		if s.tusError(w, err) {
			return
		}
		location, err := BuildTUSLocation(s.config, r, upload.ID, signed)
		if err != nil {
			_ = s.service.DeleteResumable(r.Context(), claims, upload.ID)
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
			return
		}
		w.Header().Set("Location", location)
		w.Header().Set("Upload-Offset", strconv.FormatInt(upload.Offset, 10))
		if upload.Completed {
			w.Header().Set("Tus-Complete", "1")
		}
		if upload.Offset < upload.Length {
			w.Header().Set("Upload-Expires", upload.ExpiresAt.UTC().Format(http.TimeFormat))
		}
		w.WriteHeader(http.StatusCreated)
		return
	}
	if id == "" {
		http.Error(w, "upload resource not found", http.StatusNotFound)
		return
	}
	if _, err := uuid.Parse(id); err != nil {
		http.Error(w, "upload resource not found", http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodHead:
		upload, err := s.service.GetResumable(r.Context(), claims, id)
		if s.tusError(w, err) {
			return
		}
		w.Header().Set("Upload-Length", strconv.FormatInt(upload.Length, 10))
		w.Header().Set("Upload-Offset", strconv.FormatInt(upload.Offset, 10))
		w.Header().Set("Upload-Metadata", formatTUSUploadMetadata(upload))
		if upload.Offset < upload.Length {
			w.Header().Set("Upload-Expires", upload.ExpiresAt.UTC().Format(http.TimeFormat))
		}
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
	case http.MethodPatch:
		if !strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Type")), "application/offset+octet-stream") {
			http.Error(w, "Content-Type must be application/offset+octet-stream", http.StatusUnsupportedMediaType)
			return
		}
		offset, err := strconv.ParseInt(r.Header.Get("Upload-Offset"), 10, 64)
		if err != nil {
			http.Error(w, "Upload-Offset is required", http.StatusBadRequest)
			return
		}
		upload, err := s.service.AppendResumable(r.Context(), claims, id, offset, storage.SizedBody(http.MaxBytesReader(w, r.Body, s.uploadBodyLimit()), r.ContentLength))
		if s.tusError(w, err) {
			return
		}
		w.Header().Set("Upload-Offset", strconv.FormatInt(upload.Offset, 10))
		if upload.Completed {
			w.Header().Set("Tus-Complete", "1")
		}
		if upload.Offset < upload.Length {
			w.Header().Set("Upload-Expires", upload.ExpiresAt.UTC().Format(http.TimeFormat))
		}
		w.WriteHeader(http.StatusNoContent)
	case http.MethodDelete:
		if s.tusError(w, s.service.DeleteResumable(r.Context(), claims, id)) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func parseTusMetadata(header string) (map[string]string, error) {
	result := map[string]string{}
	if header == "" {
		return result, nil
	}
	for _, item := range strings.Split(header, ",") {
		fields := strings.Fields(strings.TrimSpace(item))
		if len(fields) == 0 {
			continue
		}
		if len(fields) > 2 {
			return nil, errors.New("invalid Upload-Metadata")
		}
		if len(fields) == 1 {
			result[fields[0]] = ""
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(fields[1])
		if err != nil {
			decoded, err = base64.RawStdEncoding.DecodeString(fields[1])
			if err != nil {
				return nil, err
			}
		}
		result[fields[0]] = string(decoded)
	}
	return result, nil
}

func parseObjectMetadata(header string) (map[string]any, error) {
	if header == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(header)
	if err != nil {
		raw, err = base64.RawStdEncoding.DecodeString(header)
		if err != nil {
			return nil, err
		}
	}
	values := map[string]any{}
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, err
	}
	return values, nil
}
func (s *Server) tusError(w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, storage.ErrOffset) {
		http.Error(w, "Upload-Offset conflict", http.StatusConflict)
		return true
	}
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "upload resource not found", http.StatusNotFound)
		return true
	}
	if errors.Is(err, storage.ErrUploadExpired) {
		http.Error(w, "upload resource has expired", http.StatusGone)
		return true
	}
	if errors.Is(err, storage.ErrSize) || isRequestBodyTooLarge(err) {
		http.Error(w, "Maximum size exceeded", http.StatusRequestEntityTooLarge)
		return true
	}
	// TUS clients act on the status: 409 for an object that already exists (no upsert), 403
	// when a policy refuses the upload. Both are what upstream returns.
	if errors.Is(err, storage.ErrExists) {
		http.Error(w, "The resource already exists", http.StatusConflict)
		return true
	}
	if message, denied := storage.AccessDenied(err); denied {
		http.Error(w, message, http.StatusForbidden)
		return true
	}
	http.Error(w, err.Error(), http.StatusBadRequest)
	return true
}

func (s *Server) handleBuckets(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/bucket")
	if path == "" || path == "/" {
		switch r.Method {
		case http.MethodPost:
			var body struct {
				ID               string            `json:"id"`
				Name             string            `json:"name"`
				Public           bool              `json:"public"`
				Type             string            `json:"type"`
				FileSizeLimit    optionalFileSize  `json:"file_size_limit"`
				AllowedMimeTypes optionalMimeTypes `json:"allowed_mime_types"`
			}
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
				s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid request body")
				return
			}
			if body.Type == "ANALYTICS" {
				if s.iceberg == nil {
					s.writeError(w, http.StatusBadRequest, "409", "FeatureNotEnabled", "The feature iceberg_catalog is not enabled for this resource")
					return
				}
				if !claims.IsServiceRole() {
					s.writeError(w, http.StatusBadRequest, "403", "Unauthorized", "Access denied: Invalid role")
					return
				}
				if _, err := s.iceberg.CreateCatalog(r.Context(), body.Name); err != nil {
					s.icebergErr(w, err)
					return
				}
				s.writeJSON(w, http.StatusOK, map[string]string{"name": body.Name})
				return
			}
			if body.Type != "" && body.Type != "STANDARD" {
				s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid bucket type")
				return
			}
			err := s.service.CreateBucket(r.Context(), claims, storage.Bucket{ID: body.ID, Name: body.Name, Public: body.Public, Type: body.Type, FileSizeLimit: body.FileSizeLimit.Value, AllowedMimeTypes: body.AllowedMimeTypes.Value})
			if s.storageBucketError(w, err) {
				return
			}
			s.writeJSON(w, http.StatusOK, map[string]string{"name": body.Name})
			return
		case http.MethodGet:
			options, err := parseBucketListOptions(r)
			if err != nil {
				s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
				return
			}
			buckets, err := s.service.ListBucketsPage(r.Context(), claims, options)
			if s.storageError(w, err) {
				return
			}
			if omitBucketTypeForLegacyClient(r) {
				for index := range buckets {
					buckets[index].Type = ""
				}
			}
			s.writeJSON(w, http.StatusOK, buckets)
			return
		}
	}
	if r.Method == http.MethodGet && strings.Count(strings.Trim(path, "/"), "/") == 0 {
		bucket, err := s.service.GetBucket(r.Context(), claims, strings.Trim(path, "/"))
		if s.storageBucketError(w, err) {
			return
		}
		// Native GET /bucket/:id predates the list response's optional type
		// field and intentionally leaves it out.
		bucket.Type = ""
		s.writeJSON(w, http.StatusOK, bucket)
		return
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 2 && parts[1] == "empty" && r.Method == http.MethodPost {
		if s.storageBucketError(w, s.service.EmptyBucket(r.Context(), claims, parts[0])) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"message": "Empty bucket has been queued. Completion may take up to an hour."})
		return
	}
	if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodDelete {
		if s.storageBucketError(w, s.service.DeleteBucket(r.Context(), claims, parts[0])) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"message": "Successfully deleted"})
		return
	}
	if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodPut {
		var body struct {
			Public           *bool             `json:"public"`
			FileSizeLimit    optionalFileSize  `json:"file_size_limit"`
			AllowedMimeTypes optionalMimeTypes `json:"allowed_mime_types"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid request body")
			return
		}
		if s.storageBucketError(w, s.service.UpdateBucket(r.Context(), claims, parts[0], body.Public, body.FileSizeLimit.Value, body.FileSizeLimit.Set, body.AllowedMimeTypes.Value, body.AllowedMimeTypes.Set)) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"message": "Successfully updated"})
		return
	}
	s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
}

func (s *Server) handleObjects(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/object/sign/") {
		s.handleSignedObject(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/object/upload/sign/") {
		s.handleSignedUpload(w, r)
		return
	}
	if r.URL.Path == "/object/copy" || r.URL.Path == "/object/move" {
		s.handleCopyMove(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/object/list/") || strings.HasPrefix(r.URL.Path, "/object/list-v2/") {
		s.handleObjectList(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/object/info/") {
		s.handleObjectInfo(w, r)
		return
	}
	rest := strings.TrimPrefix(r.URL.Path, "/object/")
	public := strings.HasPrefix(rest, "public/")
	if public {
		rest = strings.TrimPrefix(rest, "public/")
	}
	authenticatedRoute := strings.HasPrefix(rest, "authenticated/")
	if authenticatedRoute {
		rest = strings.TrimPrefix(rest, "authenticated/")
	}
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodDelete {
		s.handleBulkDelete(w, r, parts[0])
		return
	}
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	bucket, name := parts[0], parts[1]
	if public {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
			return
		}
		bucketIsPublic, err := s.service.IsBucketPublic(r.Context(), bucket)
		if s.storageBucketError(w, err) {
			return
		}
		if !bucketIsPublic {
			s.storageBucketError(w, storage.ErrNotFound)
			return
		}
		s.serveObject(w, r, auth.Claims{Raw: map[string]any{}}, bucket, name, true, requestVersionID(r))
		return
	}
	if !authenticatedRoute && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		bucketIsPublic, err := s.service.IsBucketPublic(r.Context(), bucket)
		if s.storageBucketError(w, err) {
			return
		}
		if bucketIsPublic {
			s.serveObject(w, r, auth.Claims{Raw: map[string]any{}}, bucket, name, true, requestVersionID(r))
			return
		}
		claims, parseErr := s.parseBearer(r.Header.Get("Authorization"))
		if parseErr != nil {
			// Canonical routes use allowInvalidJwt upstream. An unauthenticated
			// caller must not learn whether a private object exists.
			s.storageBucketError(w, storage.ErrNotFound)
			return
		}
		s.serveObject(w, r, claims, bucket, name, false, requestVersionID(r))
		return
	}
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	switch r.Method {
	case http.MethodPost, http.MethodPut:
		upsert := r.Method == http.MethodPut || r.Header.Get("x-upsert") == "true"
		upload, uploadErr := parseObjectUploadRequest(w, r, s.standardUploadBodyLimit())
		if s.objectUploadError(w, uploadErr) {
			return
		}
		defer upload.Close()
		objectMetadata := map[string]any{}
		if upload.RobotsTag != "" {
			objectMetadata["xRobotsTag"] = upload.RobotsTag
		}
		object, err := s.service.UploadWithUserAndObjectMetadata(r.Context(), claims, bucket, name, upload.Body, upload.Size, upload.ContentType, upload.CacheControl, upsert, upload.UserMetadata, objectMetadata)
		if s.storageUploadError(w, err) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"Id": object.ID, "Key": bucket + "/" + name})
		return
	case http.MethodDelete:
		var deleteErr error
		if versionID := requestVersionID(r); versionID != nil {
			deleteErr = s.service.DeleteObjectVersion(r.Context(), claims, bucket, name, *versionID)
		} else {
			deleteErr = s.service.DeleteObject(r.Context(), claims, bucket, name)
		}
		if s.storageObjectError(w, deleteErr) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"message": "Successfully deleted"})
		return
	case http.MethodGet, http.MethodHead:
		s.serveObject(w, r, claims, bucket, name, false, requestVersionID(r))
		return
	default:
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
	}
}

func (s *Server) handleSignedObject(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/object/sign/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodPost {
		claims, ok := s.claims(w, r)
		if !ok {
			return
		}
		_ = claims
		var body struct {
			ExpiresIn int64    `json:"expiresIn"`
			Paths     []string `json:"paths"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || !auth.ValidNumericJWTExpirationSeconds(body.ExpiresIn, time.Now()) || len(body.Paths) == 0 || len(body.Paths) > 1000 {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "expiresIn and paths are required")
			return
		}
		result := make([]map[string]any, 0, len(body.Paths))
		key, err := s.objectSigningKey(r.Context())
		if err != nil {
			s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Unable to resolve signing key")
			return
		}
		authorizedObjects, err := s.service.AuthorizeObjectReads(r.Context(), claims, parts[0], body.Paths)
		if s.storageObjectError(w, err) {
			return
		}
		authorizedNames := make(map[string]struct{}, len(authorizedObjects))
		for _, object := range authorizedObjects {
			authorizedNames[object.Name] = struct{}{}
		}
		for _, path := range body.Paths {
			if _, ok := authorizedNames[path]; !ok {
				result = append(result, map[string]any{
					"error":     "Either the object does not exist or you do not have access to it",
					"path":      path,
					"signedURL": nil,
				})
				continue
			}
			token, err := auth.MintObjectTokenWithKeySeconds(key, parts[0]+"/"+path, "download", body.ExpiresIn)
			if err != nil {
				s.writeError(w, http.StatusBadRequest, "400", "BadRequest", err.Error())
				return
			}
			result = append(result, map[string]any{"error": nil, "path": path, "signedURL": "/object/sign/" + parts[0] + "/" + path + "?token=" + token})
		}
		s.writeJSON(w, http.StatusOK, result)
		return
	}
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	objectPath := parts[0] + "/" + parts[1]
	if r.Method == http.MethodPost {
		claims, ok := s.claims(w, r)
		if !ok {
			return
		}
		var body struct {
			ExpiresIn int64                  `json:"expiresIn"`
			Transform *imageTransformRequest `json:"transform"`
			VersionID string                 `json:"versionId"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || !auth.ValidNumericJWTExpirationSeconds(body.ExpiresIn, time.Now()) {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "expiresIn is required")
			return
		}
		object, err := s.service.AuthorizeObjectRead(r.Context(), claims, parts[0], parts[1])
		if s.storageObjectError(w, err) {
			return
		}
		if body.VersionID != "" && body.VersionID != object.Version {
			s.storageObjectError(w, storage.ErrNotFound)
			return
		}
		key, err := s.objectSigningKey(r.Context())
		if err != nil {
			s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Unable to resolve signing key")
			return
		}
		transformations, format, err := signedImageTransformClaims(body.Transform, s.config.ImageTransformationLimitMinSize, s.config.ImageTransformationLimitMaxSize)
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
			return
		}
		if !s.config.ImageTransformationEnabled {
			transformations, format = "", ""
		}
		token, err := auth.MintObjectTokenClaimsWithKeySeconds(key, auth.ObjectTokenClaims{
			URL: objectPath, Scope: "download", VersionID: body.VersionID,
			Transformations: transformations, Format: format,
		}, body.ExpiresIn)
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "BadRequest", err.Error())
			return
		}
		path := "/object/sign/"
		if transformations != "" {
			path = "/render/image/sign/"
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"signedURL": path + objectPath + "?token=" + token})
		return
	}
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		signedClaims, verifyErr := s.verifyObjectTokenClaims(r.Context(), r.URL.Query().Get("token"), objectPath, "download")
		if verifyErr != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidSignature", "invalid signed URL token")
			return
		}
		w.Header().Set("Expires", time.Unix(signedClaims.Exp, 0).UTC().Format(http.TimeFormat))
		var versionID *string
		if signedClaims.VersionID != "" {
			versionID = &signedClaims.VersionID
		}
		s.serveObject(w, r, trustedObjectClaims(""), parts[0], parts[1], false, versionID)
		return
	}
	s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
}

func (s *Server) handleSignedUpload(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/object/upload/sign/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	objectPath := parts[0] + "/" + parts[1]
	if r.Method == http.MethodPost {
		claims, ok := s.claims(w, r)
		if !ok {
			return
		}
		userMetadata, err := parseObjectMetadata(r.Header.Get("x-metadata"))
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid x-metadata header")
			return
		}
		upsert := r.Header.Get("x-upsert") == "true"
		if err := s.service.CheckUploadPermission(r.Context(), claims, parts[0], parts[1], claims.Sub, upsert, r.Header.Get("Content-Type"), r.ContentLength, userMetadata); s.storageUploadError(w, err) {
			return
		}
		key, err := s.objectSigningKey(r.Context())
		if err != nil {
			s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Unable to resolve signing key")
			return
		}
		token, err := auth.MintObjectTokenClaimsWithKey(key, auth.ObjectTokenClaims{
			URL: objectPath, Scope: "upload", Owner: claims.Sub, Upsert: upsert,
			Role: claims.Role, JWT: signedUploadJWTClaims(claims),
		}, s.signedUploadExpiration())
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "400", "BadRequest", err.Error())
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"url": "/object/upload/sign/" + objectPath + "?token=" + token, "token": token})
		return
	}
	if r.Method == http.MethodPut {
		token := r.URL.Query().Get("token")
		if token == "" {
			token = r.Header.Get("x-signature")
		}
		signedClaims, verifyErr := s.verifyObjectTokenClaims(r.Context(), token, objectPath, "upload")
		if verifyErr != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidSignature", "invalid signed URL token")
			return
		}
		trusted := uploadClaimsFromObjectToken(signedClaims)
		upload, uploadErr := parseObjectUploadRequest(w, r, s.standardUploadBodyLimit())
		if s.objectUploadError(w, uploadErr) {
			return
		}
		defer upload.Close()
		objectMetadata := map[string]any{}
		if upload.RobotsTag != "" {
			objectMetadata["xRobotsTag"] = upload.RobotsTag
		}
		object, err := s.service.UploadWithUserAndObjectMetadata(r.Context(), trusted, parts[0], parts[1], upload.Body, upload.Size, upload.ContentType, upload.CacheControl, signedClaims.Upsert, upload.UserMetadata, objectMetadata)
		if s.storageUploadError(w, err) {
			return
		}
		s.writeJSON(w, http.StatusOK, map[string]string{"Id": object.ID, "Key": objectPath})
		return
	}
	s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
}

func (s *Server) signedUploadExpiration() time.Duration {
	if s.config.UploadSignedURLExpiration > 0 {
		return s.config.UploadSignedURLExpiration
	}
	return 60 * time.Second
}

func trustedObjectClaims(owner string) auth.Claims {
	raw := map[string]any{"role": "service_role"}
	if owner != "" {
		raw["sub"] = owner
	}
	return auth.Claims{Role: "service_role", Sub: owner, Raw: raw}
}

func signedUploadJWTClaims(claims auth.Claims) map[string]any {
	raw := make(map[string]any, len(claims.Raw)+2)
	for name, value := range claims.Raw {
		raw[name] = value
	}
	raw["role"] = claims.Role
	if claims.Sub != "" {
		raw["sub"] = claims.Sub
	}
	return raw
}

// uploadClaimsFromObjectToken restores the caller identity that authorized
// minting, so PUT/TUS re-check metadata-dependent RLS with the actual upload
// MIME type, length and user metadata. Tokens issued by older/native nodes do
// not carry Role/JWT and retain the one-hour rolling-upgrade fallback.
func uploadClaimsFromObjectToken(claims auth.ObjectTokenClaims) auth.Claims {
	if claims.Role == "" {
		return trustedObjectClaims(claims.Owner)
	}
	raw := make(map[string]any, len(claims.JWT)+2)
	for name, value := range claims.JWT {
		raw[name] = value
	}
	raw["role"] = claims.Role
	if claims.Owner != "" {
		raw["sub"] = claims.Owner
	} else {
		delete(raw, "sub")
	}
	return auth.Claims{Role: claims.Role, Sub: claims.Owner, Raw: raw}
}

func (s *Server) handleCopyMove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	var body struct {
		BucketID          string            `json:"bucketId"`
		SourceKey         string            `json:"sourceKey"`
		DestinationBucket string            `json:"destinationBucket"`
		DestinationKey    string            `json:"destinationKey"`
		CopyMetadata      *bool             `json:"copyMetadata"`
		Metadata          map[string]string `json:"metadata"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || body.BucketID == "" || body.SourceKey == "" || body.DestinationKey == "" {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid request body")
		return
	}
	if r.URL.Path == "/object/copy" {
		copyMetadata := true
		if body.CopyMetadata != nil {
			copyMetadata = *body.CopyMetadata
		}
		userMetadata, metadataErr := parseObjectMetadata(r.Header.Get("x-metadata"))
		if metadataErr != nil {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid x-metadata header")
			return
		}
		object, err := s.service.CopyObjectWithUserMetadata(r.Context(), claims, body.BucketID, body.SourceKey, body.DestinationBucket, body.DestinationKey, copyMetadata, r.Header.Get("x-upsert") == "true", body.Metadata, userMetadata)
		if s.storageObjectError(w, err) {
			return
		}
		destination := body.DestinationBucket
		if destination == "" {
			destination = body.BucketID
		}
		s.writeJSON(w, http.StatusOK, map[string]any{"Id": object.ID, "Key": destination + "/" + body.DestinationKey})
		return
	}
	object, err := s.service.MoveObject(r.Context(), claims, body.BucketID, body.SourceKey, body.DestinationBucket, body.DestinationKey)
	if s.storageObjectError(w, err) {
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"message": "Successfully moved", "Id": object.ID, "Key": object.Name})
}

func (s *Server) handleBulkDelete(w http.ResponseWriter, r *http.Request, bucket string) {
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	var body struct {
		Prefixes []bulkDeleteRequestEntry `json:"prefixes"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || len(body.Prefixes) == 0 {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid request body")
		return
	}
	if limit, enabled := s.deleteObjectsLimit(); enabled {
		if len(body.Prefixes) > limit {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Bulk object requests are limited to "+strconv.Itoa(limit)+" objects per request.")
			return
		}
	}
	entries := make([]storage.DeleteObjectEntry, 0, len(body.Prefixes))
	for _, entry := range body.Prefixes {
		entries = append(entries, storage.DeleteObjectEntry{Name: entry.Path, VersionID: entry.VersionID})
	}
	deleted, err := s.service.DeleteObjectEntries(r.Context(), claims, bucket, entries)
	if err != nil {
		// A BulkDeleteCommittedError crosses a transaction/system boundary: the
		// returned rows are already gone from metadata, while physical cleanup or
		// lifecycle delivery is incomplete. Do not map this to the ordinary 400
		// storage error contract or invite a client to treat the operation as an
		// all-or-nothing validation failure.
		var committedErr *storage.BulkDeleteCommittedError
		if errors.As(err, &committedErr) {
			s.writeError(w, http.StatusInternalServerError, "500", "InternalError", "Object metadata was deleted, but asynchronous cleanup could not be completed")
			return
		}
		if s.storageObjectError(w, err) {
			return
		}
	}
	s.writeJSON(w, http.StatusOK, deleted)
}

type bulkDeleteRequestEntry struct {
	Path      string
	VersionID *string
}

func (entry *bulkDeleteRequestEntry) UnmarshalJSON(raw []byte) error {
	raw = bytes.TrimSpace(raw)
	var path string
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &path); err != nil {
			return err
		}
		entry.Path = path
		entry.VersionID = nil
		return nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil || len(fields) != 2 {
		return fmt.Errorf("bulk delete entry must be a path string or {path,versionId}")
	}
	pathRaw, pathOK := fields["path"]
	versionRaw, versionOK := fields["versionId"]
	if !pathOK || !versionOK || json.Unmarshal(pathRaw, &path) != nil {
		return fmt.Errorf("bulk delete version entry requires string path and versionId")
	}
	var versionID string
	if err := json.Unmarshal(versionRaw, &versionID); err != nil {
		return fmt.Errorf("bulk delete version entry requires string path and versionId")
	}
	entry.Path = path
	entry.VersionID = &versionID
	return nil
}

func (s *Server) deleteObjectsLimit() (int, bool) {
	if !s.config.RequestHardLimitsEnabled {
		return 0, false
	}
	if s.config.TenantDeleteObjectsLimit != nil {
		return *s.config.TenantDeleteObjectsLimit, true
	}
	return 1000, true
}

func (s *Server) handleObjectInfo(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/object/info/")
	public := strings.HasPrefix(rest, "public/")
	if public {
		rest = strings.TrimPrefix(rest, "public/")
	}
	authenticatedRoute := strings.HasPrefix(rest, "authenticated/")
	if authenticatedRoute {
		rest = strings.TrimPrefix(rest, "authenticated/")
	}
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" || (r.Method != http.MethodGet && r.Method != http.MethodHead) {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	claims := auth.Claims{Raw: map[string]any{}}
	allowPublic := public
	if public {
		bucketIsPublic, err := s.service.IsBucketPublic(r.Context(), parts[0])
		if s.storageBucketError(w, err) {
			return
		}
		if !bucketIsPublic {
			s.storageBucketError(w, storage.ErrNotFound)
			return
		}
	} else if authenticatedRoute {
		var ok bool
		claims, ok = s.claims(w, r)
		if !ok {
			return
		}
		allowPublic = false
	} else if !public {
		bucketIsPublic, err := s.service.IsBucketPublic(r.Context(), parts[0])
		if s.storageBucketError(w, err) {
			return
		}
		allowPublic = bucketIsPublic
		if !bucketIsPublic {
			parsed, parseErr := s.parseBearer(r.Header.Get("Authorization"))
			if parseErr != nil {
				s.storageBucketError(w, storage.ErrNotFound)
				return
			}
			claims = parsed
		}
	}
	object, err := s.service.GetObjectMetadata(r.Context(), claims, parts[0], parts[1], allowPublic)
	if s.storageObjectReadError(w, r.Context(), parts[0], err) {
		return
	}
	if versionID := r.URL.Query().Get("versionId"); versionID != "" && versionID != object.Version {
		s.storageObjectError(w, storage.ErrNotFound)
		return
	}
	etag, _ := object.Metadata["eTag"].(string)
	if etag != "" {
		w.Header().Set("ETag", responseETag(etag))
	}
	if w.Header().Get("Expires") == "" {
		if cacheControl, ok := object.Metadata["cacheControl"].(string); ok && cacheControl != "" {
			w.Header().Set("Cache-Control", cacheControl)
		}
	}
	w.Header().Set("Last-Modified", object.UpdatedAt.UTC().Format(http.TimeFormat))
	if size, ok := metadataInteger(object.Metadata["size"]); ok && r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	response := struct {
		ID           string         `json:"id"`
		Name         string         `json:"name"`
		Version      string         `json:"version"`
		BucketID     string         `json:"bucket_id"`
		Size         any            `json:"size"`
		ContentType  any            `json:"content_type"`
		CacheControl any            `json:"cache_control"`
		ETag         any            `json:"etag"`
		Metadata     map[string]any `json:"metadata"`
		LastModified time.Time      `json:"last_modified"`
		CreatedAt    time.Time      `json:"created_at"`
		ArchivedAt   any            `json:"archived_at"`
		IsDeleteMark bool           `json:"is_delete_marker"`
		IsVersioned  bool           `json:"is_versioned"`
	}{
		ID: object.ID, Name: object.Name, Version: object.Version, BucketID: object.BucketID,
		Size: metadataValue(object.Metadata, "size"), ContentType: metadataValue(object.Metadata, "mimetype"),
		CacheControl: metadataValue(object.Metadata, "cacheControl"), ETag: nullableResponseETag(object.Metadata),
		Metadata: object.UserMetadata, LastModified: object.UpdatedAt, CreatedAt: object.CreatedAt,
	}
	s.writeJSON(w, http.StatusOK, response)
}

func nullableResponseETag(metadata map[string]any) any {
	value, _ := metadataValue(metadata, "eTag").(string)
	if value == "" {
		return nil
	}
	return responseETag(value)
}

func metadataValue(metadata map[string]any, key string) any {
	if metadata == nil {
		return nil
	}
	value, ok := metadata[key]
	if !ok {
		return nil
	}
	return value
}

func metadataInteger(value any) (int64, bool) {
	switch typed := value.(type) {
	case int:
		return int64(typed), true
	case int64:
		return typed, true
	case float64:
		if typed < 0 || typed >= float64(uint64(1)<<63) || typed != float64(int64(typed)) {
			return 0, false
		}
		return int64(typed), true
	case json.Number:
		parsed, err := typed.Int64()
		return parsed, err == nil
	default:
		return 0, false
	}
}

func (s *Server) handleObjectList(w http.ResponseWriter, r *http.Request) {
	claims, ok := s.claims(w, r)
	if !ok {
		return
	}
	v2 := strings.HasPrefix(r.URL.Path, "/object/list-v2/")
	prefix := "/object/list/"
	if v2 {
		prefix = "/object/list-v2/"
	}
	bucket := strings.TrimPrefix(r.URL.Path, prefix)
	if bucket == "" || strings.Contains(bucket, "/") || r.Method != http.MethodPost {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	var body struct {
		Prefix        *string `json:"prefix"`
		Limit         *int    `json:"limit"`
		Offset        *int    `json:"offset"`
		Cursor        string  `json:"cursor"`
		Search        string  `json:"search"`
		WithDelimiter bool    `json:"with_delimiter"`
		SortBy        *struct {
			Column string `json:"column"`
			Order  string `json:"order"`
		} `json:"sortBy"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid request body")
		return
	}
	if !v2 && body.Prefix == nil {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "prefix is required")
		return
	}
	if body.Limit != nil && *body.Limit < 1 {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "limit must be at least 1")
		return
	}
	if body.Offset != nil && *body.Offset < 0 {
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "offset must be non-negative")
		return
	}
	column, order := "", ""
	if body.SortBy != nil {
		column, order = body.SortBy.Column, body.SortBy.Order
		allowedColumn := column == "name" || column == "created_at" || column == "updated_at" || (!v2 && column == "last_accessed_at")
		if !allowedColumn || (order != "" && order != "asc" && order != "desc") {
			s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "invalid sortBy")
			return
		}
	}
	prefixValue, limit, offset := "", 0, 0
	if body.Prefix != nil {
		prefixValue = *body.Prefix
	}
	if body.Limit != nil {
		limit = *body.Limit
	}
	if body.Offset != nil {
		offset = *body.Offset
	}
	if !v2 {
		objects, err := s.service.ListObjectsV1Page(r.Context(), claims, bucket, storage.ListObjectsV1Options{
			Prefix: prefixValue, Search: body.Search, SortColumn: column, SortOrder: order, Limit: limit, Offset: offset,
		})
		if s.storageError(w, err) {
			return
		}
		s.writeJSON(w, http.StatusOK, objects)
		return
	}
	delimiter := ""
	if body.WithDelimiter {
		delimiter = "/"
	}
	result, err := s.service.ListObjectsV2Page(r.Context(), claims, bucket, storage.ListObjectsV2Options{
		Prefix: prefixValue, Delimiter: delimiter, Cursor: body.Cursor, SortColumn: column, SortOrder: order, Limit: limit,
	})
	if s.storageObjectError(w, err) {
		return
	}
	s.writeJSON(w, http.StatusOK, result)
}

func (s *Server) serveObject(w http.ResponseWriter, r *http.Request, claims auth.Claims, bucket, name string, allowPublic bool, versionID *string) {
	var (
		object      storage.Object
		body        io.ReadCloser
		size        int64
		sizeKnown   = true
		contentType string
		err         error
	)
	if r.Method == http.MethodHead {
		object, err = s.service.GetObjectMetadata(r.Context(), claims, bucket, name, allowPublic)
		if err == nil {
			size, sizeKnown = metadataInteger(object.Metadata["size"])
			contentType, _ = object.Metadata["mimetype"].(string)
		}
	} else {
		object, body, size, contentType, err = s.service.GetObject(r.Context(), claims, bucket, name, allowPublic)
	}
	if s.storageObjectReadError(w, r.Context(), bucket, err) {
		return
	}
	if body != nil {
		defer body.Close()
	}
	if versionID != nil && object.Version != *versionID {
		s.storageObjectError(w, storage.ErrNotFound)
		return
	}
	if contentType != "" {
		w.Header().Set("Content-Type", contentType)
	}
	if w.Header().Get("Expires") == "" {
		if cacheControl, ok := object.Metadata["cacheControl"].(string); ok && cacheControl != "" {
			w.Header().Set("Cache-Control", cacheControl)
		}
	}
	etag := objectETag(object)
	if r.Method == http.MethodHead {
		etag, _ = objectMetadataETag(object)
	}
	if etag != "" {
		w.Header().Set("ETag", responseETag(etag))
	}
	w.Header().Set("X-Robots-Tag", objectRobotsTag(object))
	if sizeKnown {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Last-Modified", object.UpdatedAt.UTC().Format(http.TimeFormat))
	if r.URL.Query().Has("download") {
		download := r.URL.Query().Get("download")
		if download == "" {
			w.Header().Set("Content-Disposition", "attachment;")
		} else {
			encoded := strings.ReplaceAll(url.QueryEscape(download), "+", "%20")
			w.Header().Set("Content-Disposition", "attachment; filename="+encoded+"; filename*=UTF-8''"+encoded)
		}
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	if requestETagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if modified := r.Header.Get("If-Modified-Since"); modified != "" {
		if when, parseErr := http.ParseTime(modified); parseErr == nil && !object.UpdatedAt.After(when) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	start, end, ranged, rangeErr := parseS3ByteRange(r.Header.Get("Range"), size)
	if rangeErr != nil {
		w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if ranged {
		_ = body.Close()
		rangeObject, rangeBody, rangeSize, totalSize, _, rangeReadErr := s.service.GetObjectRange(r.Context(), claims, bucket, name, allowPublic, start, end)
		if s.storageObjectReadError(w, r.Context(), bucket, rangeReadErr) {
			return
		}
		defer rangeBody.Close()
		if versionID != nil && rangeObject.Version != *versionID {
			s.storageObjectError(w, storage.ErrNotFound)
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, totalSize))
		w.Header().Set("Content-Length", strconv.FormatInt(rangeSize, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.Copy(w, rangeBody)
		return
	}
	_, _ = io.Copy(w, body)
}

func requestVersionID(r *http.Request) *string {
	if r == nil || !r.URL.Query().Has("versionId") {
		return nil
	}
	versionID := r.URL.Query().Get("versionId")
	return &versionID
}
func (s *Server) claims(w http.ResponseWriter, r *http.Request) (auth.Claims, bool) {
	claims, err := s.parseBearer(r.Header.Get("Authorization"))
	if err != nil {
		if strings.Contains(err.Error(), "missing bearer token") {
			s.writeError(w, http.StatusBadRequest, "400", "Error", "authorization header is required")
		} else {
			s.writeError(w, http.StatusBadRequest, "403", "Unauthorized", err.Error())
		}
		return auth.Claims{}, false
	}
	return claims, true
}
func (s *Server) storageError(w http.ResponseWriter, err error) bool {
	return s.storageErrorFor(w, err, storageErrorResource)
}

type storageErrorContext uint8

const (
	storageErrorResource storageErrorContext = iota
	storageErrorBucket
	storageErrorObject
	storageErrorUpload
)

func (s *Server) storageBucketError(w http.ResponseWriter, err error) bool {
	return s.storageErrorFor(w, err, storageErrorBucket)
}

func (s *Server) storageObjectError(w http.ResponseWriter, err error) bool {
	return s.storageErrorFor(w, err, storageErrorObject)
}

// storageObjectReadError resolves the one ambiguous storage sentinel on a
// failed read. Native Storage reports a missing bucket as NoSuchBucket and a
// missing (or RLS-hidden) row in an existing bucket as NoSuchKey. The extra
// owner lookup only runs on the error path, so successful reads do not gain an
// additional query.
func (s *Server) storageObjectReadError(w http.ResponseWriter, ctx context.Context, bucket string, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, storage.ErrNotFound) && s.service != nil {
		exists, existsErr := s.service.BucketExistsSuper(ctx, bucket)
		if existsErr != nil {
			return s.storageError(w, existsErr)
		}
		if !exists {
			return s.storageBucketError(w, err)
		}
	}
	return s.storageObjectError(w, err)
}

func (s *Server) storageUploadError(w http.ResponseWriter, err error) bool {
	return s.storageErrorFor(w, err, storageErrorUpload)
}

func (s *Server) storageErrorFor(w http.ResponseWriter, err error, context storageErrorContext) bool {
	if err == nil {
		return false
	}
	if s.writeDatabaseDependencyError(w, err, false) {
		return true
	}
	switch {
	case errors.Is(err, storage.ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		if context == storageErrorBucket || context == storageErrorUpload {
			s.writeErrorCode(w, http.StatusBadRequest, "404", "Bucket not found", "Bucket not found", "NoSuchBucket")
		} else {
			s.writeErrorCode(w, http.StatusBadRequest, "404", "not_found", "Object not found", "NoSuchKey")
		}
	case errors.Is(err, storage.ErrExists):
		code := "ResourceAlreadyExists"
		if context == storageErrorBucket {
			code = "BucketAlreadyExists"
		} else if context == storageErrorObject || context == storageErrorUpload {
			code = "KeyAlreadyExists"
		}
		s.writeErrorCode(w, http.StatusBadRequest, "409", "Duplicate", "The resource already exists", code)
	case errors.Is(err, storage.ErrInvalidBucketName):
		s.writeError(w, http.StatusBadRequest, "400", "Invalid Input", "Bucket name invalid")
	case errors.Is(err, storage.ErrNotEmpty):
		s.writeError(w, http.StatusBadRequest, "409", "ResourceNotEmpty", "The bucket you are attempting to delete is not empty")
	case errors.Is(err, storage.ErrUnableToEmptyBucket):
		s.writeError(w, http.StatusBadRequest, "409", "InvalidRequest", "Unable to empty the bucket because it contains too many objects")
	case errors.Is(err, storage.ErrSize), isRequestBodyTooLarge(err):
		s.writeError(w, http.StatusBadRequest, "413", "Payload too large", "The object exceeded the maximum allowed size")
	case errors.Is(err, storage.ErrMime):
		s.writeError(w, http.StatusBadRequest, "415", "invalid_mime_type", "The object mime type is not allowed")
	default:
		// Upstream answers a policy or grant refusal with HTTP 400, statusCode "403" and a fixed
		// message; the database's own error text stays out of the response.
		if message, denied := storage.AccessDenied(err); denied {
			s.writeErrorCode(w, http.StatusBadRequest, "403", "Unauthorized", message, "AccessDenied")
			return true
		}
		s.writeError(w, http.StatusBadRequest, "400", "BadRequest", err.Error())
	}
	return true
}

func isRequestBodyTooLarge(err error) bool {
	var tooLarge *http.MaxBytesError
	return errors.As(err, &tooLarge)
}
func (s *Server) writeError(w http.ResponseWriter, status int, semanticStatus, kind, message string) {
	s.writeErrorCode(w, status, semanticStatus, kind, message, restErrorCode(kind, message))
}

func (s *Server) writeErrorCode(w http.ResponseWriter, status int, semanticStatus, kind, message, code string) {
	s.writeJSON(w, status, contract.Error{StatusCode: semanticStatus, Error: kind, Message: message, Code: code})
}

// restErrorCode preserves Storage's legacy error string while exposing the
// stable machine-readable code used by the native REST error contract. Route
// misses intentionally omit code: native Fastify emits its own three-field
// 404 envelope for those requests rather than a Storage domain error.
func restErrorCode(kind, message string) string {
	switch kind {
	case "InvalidRequest", "InvalidSignature", "FeatureNotEnabled", "ResourceNotEmpty", "InternalError", "AccessDenied", "MaximumCredentialsLimit", "S3VectorMaxBucketsExceeded", "S3VectorMaxIndexesExceeded":
		return kind
	case "BadRequest", "Error", "NoContentProvided", "invalid_x_robots_tag":
		return "InvalidRequest"
	case "Unauthorized":
		return "AccessDenied"
	case "Invalid Input":
		return "InvalidBucketName"
	case "Duplicate":
		return "ResourceAlreadyExists"
	case "Payload too large":
		return "EntityTooLarge"
	case "invalid_mime_type":
		return "InvalidMimeType"
	case "InvalidTenant":
		return "TenantNotFound"
	case "S3VectorConflictException":
		return "ConflictException"
	case "S3VectorNotFoundException":
		return "NotFoundException"
	case "S3VectorBucketNotEmpty":
		return "VectorBucketNotEmpty"
	case "not_found":
		if message == "Object not found" {
			return "NoSuchKey"
		}
		if message == "Tenant not found" {
			return "TenantNotFound"
		}
	case "NotFound":
		if message == "Tenant not found" {
			return "TenantNotFound"
		}
		if message == "JWK not found" {
			return "NoSuchKey"
		}
	}
	return ""
}
func (s *Server) writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
