package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestAdminTenantCapabilitiesResponseIntegration(t *testing.T) {
	db, databaseURL := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	const encryptionKey = "admin-capabilities-integration-key"
	prefix := "admin-capabilities-" + uuid.NewString()
	nativeTenantID := prefix + "-native"
	historicalTenantID := prefix + "-historical"
	failedTenantID := prefix + "-failed"
	encrypt := func(value string) string {
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.tenants
(id,anon_key,database_url,jwt_secret,service_key,migrations_version,migrations_status)
values
  ($1,$4,$5,$6,$7,'optimise-existing-functions','COMPLETED'),
  ($2,$4,$5,$6,$7,'go-storage-bootstrap-v8','COMPLETED'),
  ($3,$4,$5,$6,$7,$8,'FAILED')`,
			nativeTenantID, historicalTenantID, failedTenantID,
			encrypt("anon"), encrypt(databaseURL), encrypt("jwt"), encrypt("service"), database.CurrentBootstrapVersion)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "delete from public.tenants where id=any($1::text[])", []string{nativeTenantID, historicalTenantID, failedTenantID})
			return err
		})
	})

	admin := NewAdmin(config.Config{
		MultiTenant: true, EncryptionKey: encryptionKey, AdminAPIKeys: []string{"admin-key"},
	}, storage.New(db, nil, "default"))
	capabilities := getAdminTenantCapabilities(t, admin, nativeTenantID)
	if !capabilities["list_V2"] || capabilities["iceberg_catalog"] || len(capabilities) != 2 {
		t.Fatalf("native threshold capabilities = %#v", capabilities)
	}
	capabilities = getAdminTenantCapabilities(t, admin, historicalTenantID)
	if !capabilities["list_V2"] || !capabilities["iceberg_catalog"] {
		t.Fatalf("completed historical Go bootstrap capabilities = %#v", capabilities)
	}

	capabilities = getAdminTenantCapabilities(t, admin, failedTenantID)
	if capabilities["list_V2"] || capabilities["iceberg_catalog"] {
		t.Fatalf("failed Go bootstrap capabilities = %#v", capabilities)
	}
}

func getAdminTenantCapabilities(t *testing.T, admin *Server, tenantID string) map[string]bool {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/tenants/"+tenantID, nil)
	request.Header.Set("apikey", "admin-key")
	response := httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("get tenant capabilities = %d %s", response.Code, response.Body.String())
	}
	var body struct {
		Capabilities map[string]bool `json:"capabilities"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	return body.Capabilities
}

func TestAdminMetricsConfigControlsHTTPMetricsIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	original := map[string]bool{}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(t.Context(), `select name,enabled from storage.admin_metrics_config
where name in ($1,$2,$3)`, httpMetricDefinitions[0].name, httpMetricDefinitions[1].name, legacyHTTPMetricsConfigName)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			var enabled bool
			if err := rows.Scan(&name, &enabled); err != nil {
				return err
			}
			original[name] = enabled
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `delete from storage.admin_metrics_config where name in ($1,$2,$3)`,
				httpMetricDefinitions[0].name, httpMetricDefinitions[1].name, legacyHTTPMetricsConfigName); err != nil {
				return err
			}
			for name, enabled := range original {
				if _, err := tx.Exec(ctx, `insert into storage.admin_metrics_config(name,enabled) values($1,$2)`, name, enabled); err != nil {
					return err
				}
			}
			return nil
		})
		processHTTPMetricControls.apply(map[string]bool{
			httpMetricDefinitions[0].name: true,
			httpMetricDefinitions[1].name: true,
		})
	})

	service := storage.New(db, nil, "default")
	admin := NewAdmin(config.Config{MultiTenant: true, PrometheusMetricsEnabled: true, AdminAPIKeys: []string{"admin-key"}}, service)
	api := New(config.Config{PrometheusMetricsEnabled: true}, service)
	admin.UseHTTPMetricsFrom(api)

	setAdminMetrics(t, admin, false, false)
	if err := api.Ready(); err != nil {
		t.Fatalf("API readiness with persisted metric controls: %v", err)
	}
	api.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/status", nil))
	response := httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if strings.Contains(response.Body.String(), "storage_http_requests_total") || strings.Contains(response.Body.String(), "storage_http_request_duration_seconds") {
		t.Fatalf("disabled metric families were exposed: %q", response.Body.String())
	}

	setAdminMetrics(t, admin, true, false)
	api.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/status", nil))
	response = httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(response.Body.String(), `storage_http_requests_total{method="GET",route="/status",status="200"} 1`) ||
		strings.Contains(response.Body.String(), "storage_http_request_duration_seconds") {
		t.Fatalf("counter-only metric response = %q", response.Body.String())
	}

	setAdminMetrics(t, admin, false, true)
	api.Handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/status", nil))
	response = httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if strings.Contains(response.Body.String(), "storage_http_requests_total") ||
		!strings.Contains(response.Body.String(), `storage_http_request_duration_seconds_count{method="GET",route="/status",status="200"} 1`) {
		t.Fatalf("duration-only metric response = %q", response.Body.String())
	}
}

func TestListenForMetricUpdatesReloadsExternalChangesIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})

	api := New(config.Config{PrometheusMetricsEnabled: true}, storage.New(db, nil, "default"))
	if err := api.Ready(); err != nil {
		t.Fatal(err)
	}
	listenerContext, cancelListener := context.WithCancel(t.Context())
	listenerStopped := make(chan struct{})
	var listenerErr error
	go func() {
		listenerErr = api.ListenForMetricUpdates(listenerContext)
		close(listenerStopped)
	}()
	t.Cleanup(func() {
		cancelListener()
		select {
		case <-listenerStopped:
			if listenerErr != nil && !errors.Is(listenerErr, context.Canceled) {
				t.Errorf("metric listener shutdown: %v", listenerErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("metric listener did not stop")
		}
	})

	// Update the registry directly, as a separate Admin replica would. Retry
	// the idempotent update until the listener has completed LISTEN and applied
	// the notification; this avoids relying on timing-only startup sleeps.
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case <-listenerStopped:
			t.Fatalf("metric listener stopped before reload: %v", listenerErr)
		default:
		}
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `update storage.admin_metrics_config
set enabled=false,updated_at=now() where name='storage_http_requests_total'`)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		counterEnabled, durationEnabled := processHTTPMetricControls.snapshot()
		if !counterEnabled && durationEnabled {
			break
		}
		if time.Now().After(deadline) {
			var stored bool
			if err := db.Super(t.Context(), func(tx pgx.Tx) error {
				return tx.QueryRow(t.Context(), `select enabled from storage.admin_metrics_config where name='storage_http_requests_total'`).Scan(&stored)
			}); err != nil {
				t.Fatal(err)
			}
			t.Fatalf("external metric update was not reloaded: counter=%v duration=%v stored=%v max_connections=%d", counterEnabled, durationEnabled, stored, db.MaxConnections())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestListenForMetricUpdatesCannotLoseBoundaryUpdateIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})
	processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})

	api := New(config.Config{PrometheusMetricsEnabled: true}, storage.New(db, nil, "default"))
	listenerContext, cancelListener := context.WithCancel(t.Context())
	listenerStopped := make(chan error, 1)
	boundaryUpdated := make(chan struct{})
	go func() {
		listenerStopped <- api.listenForMetricUpdates(listenerContext, func() error {
			err := db.Super(listenerContext, func(tx pgx.Tx) error {
				_, err := tx.Exec(listenerContext, `update storage.admin_metrics_config
set enabled=false,updated_at=now() where name='storage_http_requests_total'`)
				return err
			})
			close(boundaryUpdated)
			return err
		})
	}()
	t.Cleanup(func() {
		cancelListener()
		select {
		case err := <-listenerStopped:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("metric listener shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("metric listener did not stop")
		}
	})

	select {
	case <-boundaryUpdated:
	case err := <-listenerStopped:
		t.Fatalf("listener stopped at subscription boundary: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not reach subscription boundary")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		counterEnabled, durationEnabled := processHTTPMetricControls.snapshot()
		if !counterEnabled && durationEnabled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("single boundary update was lost: counter=%v duration=%v", counterEnabled, durationEnabled)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func setAdminMetrics(t *testing.T, admin *Server, counter, duration bool) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"metrics": []map[string]any{
		{"name": httpMetricDefinitions[0].name, "enabled": counter},
		{"name": httpMetricDefinitions[1].name, "enabled": duration},
	}})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPut, "/metrics/config", bytes.NewReader(body))
	request.Header.Set("apikey", "admin-key")
	response := httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("set metrics = %d %s", response.Code, response.Body.String())
	}
	var result struct {
		Metrics []struct {
			Name    string `json:"name"`
			Type    string `json:"type"`
			Enabled bool   `json:"enabled"`
		} `json:"metrics"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Metrics) != len(httpMetricDefinitions) || result.Metrics[0].Type != "counter" || result.Metrics[1].Type != "histogram" ||
		result.Metrics[0].Enabled != counter || result.Metrics[1].Enabled != duration {
		t.Fatalf("metrics config response = %#v", result.Metrics)
	}
}

func newDisposableAdminDatabase(t *testing.T) (*database.Pool, string) {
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
	databaseName := "go_storage_admin_metrics_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(t.Context(), "create database "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		admin.Close()
		t.Fatalf("create disposable database: %v", err)
	}
	targetURLConfig, err := url.Parse(databaseURL)
	if err != nil || (targetURLConfig.Scheme != "postgres" && targetURLConfig.Scheme != "postgresql") {
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("GO_STORAGE_TEST_DATABASE_URL must be a PostgreSQL URL for disposable server tests")
	}
	targetURLConfig.Path = "/" + databaseName
	targetURL := targetURLConfig.String()
	db, err := database.Open(t.Context(), targetURL)
	if err != nil {
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("open disposable database: %v", err)
	}
	t.Cleanup(func() {
		db.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = admin.Exec(ctx, `select pg_terminate_backend(pid) from pg_stat_activity where datname=$1`, databaseName)
		if _, err := admin.Exec(ctx, "drop database if exists "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
			t.Errorf("drop disposable database %s: %v", databaseName, err)
		}
		admin.Close()
	})
	return db, targetURL
}
