package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/contract"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/s3auth"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func testConfig() config.Config {
	return config.Config{Version: "test-version"}
}

func TestDynamicTenantSinkUsesExternalQueueDatabase(t *testing.T) {
	controlDB := &database.Pool{}
	tenantDB := &database.Pool{}
	queueDB := &database.Pool{}
	cfg := config.Config{PGQueueEnabled: true, PGQueueConnectionURL: "postgresql://queue/jobs"}
	root := NewWithQueueDatabase(cfg, queueDB, storage.New(controlDB, nil, "default"))
	if !root.dataQueue(tenantDB, cfg).UsesExternalDatabase() {
		t.Fatal("dynamic tenant sink did not retain the configured external queue database")
	}
	local := New(config.Config{PGQueueEnabled: true}, storage.New(controlDB, nil, "default"))
	if local.dataQueue(tenantDB, config.Config{PGQueueEnabled: true}).UsesExternalDatabase() {
		t.Fatal("tenant-local outbox was disabled without PG_QUEUE_CONNECTION_URL")
	}
}

func TestMultitenantRootDoesNotConstructVectorDataPlane(t *testing.T) {
	service := storage.New(nil, nil, "default")
	root := New(config.Config{MultiTenant: true, VectorEnabled: true, VectorBucketProvider: "pgvector"}, service)
	if root.vectors != nil {
		t.Fatal("multitenant root constructed a Vector data-plane service on the control database")
	}

	single := New(config.Config{VectorEnabled: true, VectorBucketProvider: "pgvector"}, service)
	if single.vectors == nil {
		t.Fatal("single-tenant server did not construct its Vector service")
	}
}

func TestS3PayloadSignatureFailureIsForbidden(t *testing.T) {
	response := httptest.NewRecorder()
	server := &Server{}
	server.writeS3ServiceError(response, fmt.Errorf("backend upload: %w", s3auth.ErrInvalidSignature), "bucket/key")
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "<Code>SignatureDoesNotMatch</Code>") {
		t.Fatalf("signature error response = %d %q", response.Code, response.Body.String())
	}
}

func TestS3BodyLimitFailureIsEntityTooLarge(t *testing.T) {
	response := httptest.NewRecorder()
	server := &Server{}
	server.writeS3ServiceError(response, fmt.Errorf("backend upload: %w", &http.MaxBytesError{Limit: 10}), "bucket/key")
	if response.Code != http.StatusRequestEntityTooLarge || !strings.Contains(response.Body.String(), "<Code>EntityTooLarge</Code>") {
		t.Fatalf("body limit response = %d %q", response.Code, response.Body.String())
	}
}

func TestNativeTenantResponseCanRedactSecrets(t *testing.T) {
	tenant := controlplane.Tenant{
		ID: "tenant-a", AnonKey: "anon", DatabaseURL: "postgres://secret",
		JWTSecret: "jwt", ServiceKey: "service", FileSizeLimit: 123,
	}
	redacted := nativeTenantResponse(tenant, true, false, false, false)
	for _, field := range []string{"anonKey", "databaseUrl", "databasePoolUrl", "jwtSecret", "jwks", "serviceKey"} {
		if _, exists := redacted[field]; exists {
			t.Fatalf("redacted response contains %s", field)
		}
	}
	if redacted["id"] != "tenant-a" || redacted["fileSizeLimit"] != int64(123) {
		t.Fatalf("redacted response lost public fields: %#v", redacted)
	}
	visible := nativeTenantResponse(tenant, false, true, false, false)
	if visible["anonKey"] != "anon" || visible["databaseUrl"] != "postgres://secret" {
		t.Fatalf("sensitive response = %#v", visible)
	}
	if _, exists := visible["id"]; exists {
		t.Fatal("single tenant response unexpectedly contains id")
	}
}

func TestNativeTenantResponseUsesEffectiveFeatureFlags(t *testing.T) {
	tests := []struct {
		name                   string
		tenantEnabled          bool
		globallyEnabled        bool
		wantEffectiveFeatureOn bool
	}{
		{name: "disabled", wantEffectiveFeatureOn: false},
		{name: "tenant enabled", tenantEnabled: true, wantEffectiveFeatureOn: true},
		{name: "globally enabled", globallyEnabled: true, wantEffectiveFeatureOn: true},
		{name: "both enabled", tenantEnabled: true, globallyEnabled: true, wantEffectiveFeatureOn: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenant := controlplane.Tenant{
				FeatureIcebergCatalog: tt.tenantEnabled,
				FeatureVectorBuckets:  tt.tenantEnabled,
			}
			response := nativeTenantResponse(tenant, false, false, tt.globallyEnabled, tt.globallyEnabled)
			features := response["features"].(map[string]any)
			iceberg := features["icebergCatalog"].(map[string]any)["enabled"]
			vector := features["vectorBuckets"].(map[string]any)["enabled"]
			if iceberg != tt.wantEffectiveFeatureOn || vector != tt.wantEffectiveFeatureOn {
				t.Fatalf("effective feature flags = iceberg:%v vector:%v, want %v", iceberg, vector, tt.wantEffectiveFeatureOn)
			}
		})
	}
}

func TestStatusMatchesStorageContract(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/status", nil)
	response := httptest.NewRecorder()

	New(testConfig()).Handler().ServeHTTP(response, request)

	if got, want := response.Code, http.StatusOK; got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
	if got := response.Body.String(); got != "" {
		t.Fatalf("body = %q, want empty body", got)
	}
}

func TestVersionReturnsPlainText(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/version", nil)
	response := httptest.NewRecorder()

	New(testConfig()).Handler().ServeHTTP(response, request)

	if got, want := response.Code, http.StatusOK; got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
	if got, want := response.Body.String(), "test-version"; got != want {
		t.Fatalf("body = %q, want %q", got, want)
	}
	if got := response.Header().Get("Content-Type"); !strings.HasPrefix(got, "text/plain") {
		t.Fatalf("Content-Type = %q, want text/plain", got)
	}
}

func TestTUSNegotiationAndExpirationExtension(t *testing.T) {
	server := New(testConfig(), storage.New(nil, nil, "default"))

	missingVersion := httptest.NewRecorder()
	server.Handler().ServeHTTP(missingVersion, httptest.NewRequest(http.MethodHead, "/upload/resumable/00000000-0000-0000-0000-000000000000", nil))
	if missingVersion.Code != http.StatusPreconditionFailed {
		t.Fatalf("missing Tus-Resumable status = %d", missingVersion.Code)
	}

	options := httptest.NewRecorder()
	server.Handler().ServeHTTP(options, httptest.NewRequest(http.MethodOptions, "/upload/resumable", nil))
	if options.Code != http.StatusNoContent || !strings.Contains(options.Header().Get("Tus-Extension"), "expiration") {
		t.Fatalf("TUS OPTIONS = %d extensions=%q", options.Code, options.Header().Get("Tus-Extension"))
	}
}

func TestUnknownRouteUsesStableErrorBody(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/missing", nil)
	response := httptest.NewRecorder()

	New(testConfig()).Handler().ServeHTTP(response, request)

	if got, want := response.Code, http.StatusNotFound; got != want {
		t.Fatalf("status = %d, want %d", got, want)
	}
	for _, expected := range []string{"\"statusCode\":\"404\"", "\"error\":\"not_found\""} {
		if !strings.Contains(response.Body.String(), expected) {
			t.Fatalf("body = %q, want %q", response.Body.String(), expected)
		}
	}
	if strings.Contains(response.Body.String(), "\"code\"") {
		t.Fatalf("body = %q, native route-miss envelope must omit a domain code", response.Body.String())
	}
}

func TestStorageErrorsExposeNativeStableCodes(t *testing.T) {
	tests := []struct {
		name        string
		err         error
		context     storageErrorContext
		wantError   string
		wantMessage string
		wantCode    string
	}{
		{name: "missing bucket", err: storage.ErrNotFound, context: storageErrorBucket, wantError: "Bucket not found", wantMessage: "Bucket not found", wantCode: "NoSuchBucket"},
		{name: "missing object", err: storage.ErrNotFound, context: storageErrorObject, wantError: "not_found", wantMessage: "Object not found", wantCode: "NoSuchKey"},
		{name: "duplicate bucket", err: storage.ErrExists, context: storageErrorBucket, wantError: "Duplicate", wantMessage: "The resource already exists", wantCode: "BucketAlreadyExists"},
		{name: "duplicate object", err: storage.ErrExists, context: storageErrorUpload, wantError: "Duplicate", wantMessage: "The resource already exists", wantCode: "KeyAlreadyExists"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			server := &Server{}
			if !server.storageErrorFor(response, tt.err, tt.context) {
				t.Fatal("storage error was not handled")
			}
			if response.Code != http.StatusBadRequest {
				t.Fatalf("HTTP status = %d, want 400", response.Code)
			}
			var payload contract.Error
			if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if payload.StatusCode != map[error]string{storage.ErrNotFound: "404", storage.ErrExists: "409"}[tt.err] || payload.Error != tt.wantError || payload.Message != tt.wantMessage || payload.Code != tt.wantCode {
				t.Fatalf("response = %#v", payload)
			}
		})
	}
}

func TestWriteErrorMapsLegacyNamesToNativeStableCodes(t *testing.T) {
	tests := []struct {
		kind, message, wantCode string
	}{
		{kind: "InvalidRequest", message: "bad request", wantCode: "InvalidRequest"},
		{kind: "Unauthorized", message: "Access denied: Invalid role", wantCode: "AccessDenied"},
		{kind: "Payload too large", message: "too large", wantCode: "EntityTooLarge"},
		{kind: "invalid_mime_type", message: "not allowed", wantCode: "InvalidMimeType"},
		{kind: "S3VectorConflictException", message: "exists", wantCode: "ConflictException"},
	}
	for _, tt := range tests {
		response := httptest.NewRecorder()
		(&Server{}).writeError(response, http.StatusBadRequest, "400", tt.kind, tt.message)
		var payload contract.Error
		if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode %q response: %v", tt.kind, err)
		}
		if payload.Code != tt.wantCode {
			t.Errorf("kind %q code = %q, want %q", tt.kind, payload.Code, tt.wantCode)
		}
	}
}

func TestPrometheusMetricsAreOptInAndRecordRequests(t *testing.T) {
	cfg := testConfig()
	cfg.PrometheusMetricsEnabled = true
	server := New(cfg)
	server.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/status", nil))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "storage_http_requests_total{method=\"GET\",route=\"/status\",status=\"200\"} 1") {
		t.Fatalf("unexpected metrics response: %d %q", response.Code, response.Body.String())
	}
}

func TestPrometheusMetricsExposureMatchesDeploymentMode(t *testing.T) {
	for _, test := range []struct {
		name string
		api  *Server
		want int
	}{
		{name: "single tenant data", api: New(config.Config{PrometheusMetricsEnabled: true}), want: http.StatusOK},
		{name: "multitenant data", api: New(config.Config{PrometheusMetricsEnabled: true, MultiTenant: true}), want: http.StatusNotFound},
		{name: "multitenant admin", api: NewAdmin(config.Config{PrometheusMetricsEnabled: true, MultiTenant: true}), want: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := httptest.NewRecorder()
			test.api.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
			if response.Code != test.want {
				t.Fatalf("GET /metrics = %d %q, want %d", response.Code, response.Body.String(), test.want)
			}
		})
	}
}

func TestMultitenantAdminMetricsExposeDataRequests(t *testing.T) {
	defer processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})
	processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})

	cfg := config.Config{
		PrometheusMetricsEnabled:    true,
		MultiTenant:                 true,
		RequestXForwardedHostRegexp: regexp.MustCompile(`^([a-z0-9-]+)\.example\.com$`),
	}
	dataAPI := New(cfg)
	adminAPI := NewAdmin(cfg)
	adminAPI.UseHTTPMetricsFrom(dataAPI)

	dataResponse := httptest.NewRecorder()
	dataAPI.Handler().ServeHTTP(dataResponse, httptest.NewRequest(http.MethodGet, "/status", nil))
	if dataResponse.Code != http.StatusBadRequest {
		t.Fatalf("multitenant data request = %d, want %d", dataResponse.Code, http.StatusBadRequest)
	}

	dataMetrics := httptest.NewRecorder()
	dataAPI.Handler().ServeHTTP(dataMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if dataMetrics.Code != http.StatusNotFound {
		t.Fatalf("multitenant data GET /metrics = %d, want %d", dataMetrics.Code, http.StatusNotFound)
	}

	adminMetrics := httptest.NewRecorder()
	adminAPI.Handler().ServeHTTP(adminMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	want := `storage_http_requests_total{method="GET",route="/status",status="400"} 1`
	if adminMetrics.Code != http.StatusOK || !strings.Contains(adminMetrics.Body.String(), want) {
		t.Fatalf("multitenant Admin metrics = %d %q, want %q", adminMetrics.Code, adminMetrics.Body.String(), want)
	}
}

func TestPrometheusMetricsBoundUnknownRoutesAndMethods(t *testing.T) {
	if got := metricsRoute("/attacker/unique/value"); got != "unknown" {
		t.Fatalf("unknown route label = %q", got)
	}
	if got := metricsMethod("ATTACKER-UNIQUE-METHOD"); got != "OTHER" {
		t.Fatalf("unknown method label = %q", got)
	}
}

func TestHealthReportsDatabaseState(t *testing.T) {
	response := httptest.NewRecorder()
	New(testConfig(), storage.New(nil, nil, "default")).Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))
	if response.Code != http.StatusOK || response.Body.String() != "{\"healthy\":false}\n" {
		t.Fatalf("health response = %d %q", response.Code, response.Body.String())
	}
}

func TestTenantS3ProtocolFeatureCannotBypassGlobalGate(t *testing.T) {
	t.Run("tenant disables globally enabled protocol", func(t *testing.T) {
		cfg := config.Config{S3ProtocolEnabled: true}
		applyTenantFeatureConfig(&cfg, map[string]any{
			"features": map[string]any{"s3Protocol": map[string]any{"enabled": false}},
		})
		if cfg.S3ProtocolEnabled {
			t.Fatal("tenant-disabled S3 protocol remained enabled")
		}
	})

	t.Run("tenant cannot enable globally disabled protocol", func(t *testing.T) {
		cfg := config.Config{S3ProtocolEnabled: false}
		applyTenantFeatureConfig(&cfg, map[string]any{
			"features": map[string]any{"s3Protocol": map[string]any{"enabled": true}},
		})
		if cfg.S3ProtocolEnabled {
			t.Fatal("tenant feature bypassed global S3 protocol disable")
		}
	})
}
