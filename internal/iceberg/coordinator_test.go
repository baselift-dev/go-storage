package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestConfiguredShardsAreDeterministic(t *testing.T) {
	cfg := config.Config{IcebergShards: []string{" shard-b ", "", "shard-a", "shard-b"}, IcebergWarehouse: "fallback"}
	if got, want := configuredShards(cfg), []string{"shard-a", "shard-b"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("configuredShards() = %#v, want %#v", got, want)
	}
	cfg.IcebergShards = nil
	if got, want := configuredShards(cfg), []string{"fallback"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("configuredShards() fallback = %#v, want %#v", got, want)
	}
}

func TestDisplayRemoteTableKeyDoesNotExposeNUL(t *testing.T) {
	key := remoteTableKey("warehouse-a", "tenant_namespace", "events")
	if got, want := displayRemoteTableKey(key), "warehouse-a/tenant_namespace/events"; got != want {
		t.Fatalf("displayRemoteTableKey() = %q, want %q", got, want)
	}
	if strings.ContainsRune(displayRemoteTableKey(key), '\x00') {
		t.Fatal("displayRemoteTableKey() retained a NUL delimiter")
	}
}

func TestCoordinatorConfigurationFailsClosed(t *testing.T) {
	base := config.Config{
		IcebergEnabled:         true,
		IcebergCatalogURL:      "https://catalog.example/v1",
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "token",
		IcebergWarehouse:       "warehouse",
		TenantID:               "default",
	}
	tests := []struct {
		name string
		edit func(*config.Config)
		want string
	}{
		{name: "disabled", edit: func(c *config.Config) { c.IcebergEnabled = false }, want: "ICEBERG_ENABLED"},
		{name: "missing URL", edit: func(c *config.Config) { c.IcebergCatalogURL = "" }, want: "ICEBERG_CATALOG_URL"},
		{name: "missing token", edit: func(c *config.Config) { c.IcebergCatalogToken = "" }, want: "ICEBERG_CATALOG_AUTH_TOKEN"},
		{name: "missing shard", edit: func(c *config.Config) { c.IcebergWarehouse = "" }, want: "ICEBERG_SHARDS"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := base
			test.edit(&cfg)
			_, err := NewCoordinator(&database.Pool{}, nil, cfg, "default")
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("NewCoordinator() error = %v, want %q", err, test.want)
			}
		})
	}
	if _, err := NewCoordinator(nil, nil, base, "default"); err == nil || !strings.Contains(err.Error(), "control database") {
		t.Fatalf("nil control database error = %v", err)
	}
}

func TestCoordinatorAllowsSigV4DefaultCredentialProvider(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "provider-access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "provider-secret")
	t.Setenv("AWS_SESSION_TOKEN", "provider-session")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	cfg := config.Config{
		IcebergEnabled:         true,
		IcebergCatalogURL:      "https://catalog.example/v1",
		IcebergCatalogAuthType: "sigv4",
		IcebergWarehouse:       "warehouse",
		StorageS3Region:        "us-east-1",
	}
	coordinator, err := NewCoordinator(&database.Pool{}, nil, cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	if coordinator.effectiveTenantID() != "default" {
		t.Fatalf("effective tenant = %q", coordinator.effectiveTenantID())
	}
}

type fakeCleanupRemote struct {
	tables            map[string][]string
	missingOnDrop     map[string]bool
	droppedTables     []string
	droppedNamespaces []string
}

func remoteTestKey(parts ...string) string { return strings.Join(parts, "/") }

func (f *fakeCleanupRemote) listNamespaces(context.Context, string) ([]string, error) {
	return nil, errors.New("not used")
}

func (f *fakeCleanupRemote) listTables(_ context.Context, warehouse, namespace string) ([]string, error) {
	tables, ok := f.tables[remoteTestKey(warehouse, namespace)]
	if !ok {
		return nil, &remoteError{Status: http.StatusNotFound}
	}
	return append([]string(nil), tables...), nil
}

func (f *fakeCleanupRemote) loadTable(context.Context, string, string, string) (remoteTableState, error) {
	return remoteTableState{}, errors.New("not used")
}

func (f *fakeCleanupRemote) dropTable(_ context.Context, warehouse, namespace, table string) error {
	key := remoteTestKey(warehouse, namespace)
	call := remoteTestKey(warehouse, namespace, table)
	f.droppedTables = append(f.droppedTables, call)
	values := f.tables[key]
	for index, value := range values {
		if value == table {
			f.tables[key] = append(values[:index:index], values[index+1:]...)
			break
		}
	}
	if f.missingOnDrop[call] {
		return &remoteError{Status: http.StatusNotFound}
	}
	return nil
}

func (f *fakeCleanupRemote) dropNamespace(_ context.Context, warehouse, namespace string) error {
	f.droppedNamespaces = append(f.droppedNamespaces, remoteTestKey(warehouse, namespace))
	delete(f.tables, remoteTestKey(warehouse, namespace))
	return nil
}

func TestCleanupRemoteCatalogIsIdempotentAndRemovesOrphans(t *testing.T) {
	remote := &fakeCleanupRemote{
		tables: map[string][]string{
			remoteTestKey("shard-a", "tenant_namespace"): {"known", "remote-orphan", "already-gone"},
		},
		missingOnDrop: map[string]bool{
			remoteTestKey("shard-a", "tenant_namespace", "already-gone"): true,
		},
	}
	coordinator := &Coordinator{shards: []string{"shard-a", "shard-b"}, remote: remote}
	state := coordinatorCatalogState{Namespaces: []coordinatorNamespaceState{{
		ID:         "namespace-id",
		RemoteName: "tenant_namespace",
		Tables:     []coordinatorTableState{{Name: "known", ShardKey: "shard-a"}},
	}}}
	if err := coordinator.cleanupRemoteCatalog(t.Context(), state); err != nil {
		t.Fatal(err)
	}
	sort.Strings(remote.droppedTables)
	wantTables := []string{
		"shard-a/tenant_namespace/already-gone",
		"shard-a/tenant_namespace/known",
		"shard-a/tenant_namespace/remote-orphan",
	}
	if !reflect.DeepEqual(remote.droppedTables, wantTables) {
		t.Fatalf("dropped tables = %#v, want %#v", remote.droppedTables, wantTables)
	}
	if want := []string{"shard-a/tenant_namespace"}; !reflect.DeepEqual(remote.droppedNamespaces, want) {
		t.Fatalf("dropped namespaces = %#v, want %#v", remote.droppedNamespaces, want)
	}
	// A retry after the first cleanup sees only 404s and still succeeds.
	if err := coordinator.cleanupRemoteCatalog(t.Context(), state); err != nil {
		t.Fatalf("idempotent cleanup retry: %v", err)
	}
}

func TestRemoteCoordinatorPaginationAndPurge(t *testing.T) {
	requests := make(chan *url.URL, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		copyURL := *r.URL
		requests <- &copyURL
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/namespaces") && r.URL.Query().Get("pageToken") == "":
			_, _ = w.Write([]byte(`{"namespaces":[["ns-a"]],"next-page-token":"next-ns"}`))
		case strings.HasSuffix(r.URL.Path, "/namespaces"):
			_, _ = w.Write([]byte(`{"namespaces":[["ns-b"]]}`))
		case r.URL.Query().Get("pageToken") == "":
			_, _ = w.Write([]byte(`{"identifiers":[{"namespace":["ns-a"],"name":"table-a"}],"next-page-token":"next-table"}`))
		default:
			_, _ = w.Write([]byte(`{"identifiers":[{"namespace":["ns-a"],"name":"table-b"}]}`))
		}
	}))
	defer server.Close()
	client, err := newRemote(config.Config{
		IcebergCatalogURL:      server.URL,
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "token",
		IcebergCatalogPathMode: config.IcebergCatalogPathModeWarehouse,
	})
	if err != nil {
		t.Fatal(err)
	}
	remote := &remoteCoordinatorClient{client: client}
	namespaces, err := remote.listNamespaces(t.Context(), "warehouse")
	if err != nil || !reflect.DeepEqual(namespaces, []string{"ns-a", "ns-b"}) {
		t.Fatalf("listNamespaces() = %#v, %v", namespaces, err)
	}
	tables, err := remote.listTables(t.Context(), "warehouse", "ns-a")
	if err != nil || !reflect.DeepEqual(tables, []string{"table-a", "table-b"}) {
		t.Fatalf("listTables() = %#v, %v", tables, err)
	}
	if err := remote.dropTable(t.Context(), "warehouse", "ns-a", "table-a"); err != nil {
		t.Fatal(err)
	}
	var deleteURL *url.URL
	for index := 0; index < 5; index++ {
		requestURL := <-requests
		if strings.Contains(requestURL.Path, "/tables/table-a") {
			deleteURL = requestURL
		}
	}
	if deleteURL == nil || deleteURL.Query().Get("purgeRequested") != "true" {
		t.Fatalf("coordinator delete URL = %v, want purgeRequested=true", deleteURL)
	}
}

func TestRemoteCoordinatorRejectsMalformedCollections(t *testing.T) {
	tests := []struct {
		name     string
		response string
		tables   bool
	}{
		{name: "missing namespaces", response: `{}`},
		{name: "namespaces is not an array", response: `{"namespaces":{}}`},
		{name: "namespace identifier is not an array", response: `{"namespaces":["ns"]}`},
		{name: "namespace page token is not a string", response: `{"namespaces":[],"next-page-token":3}`},
		{name: "identifiers is not an array", response: `{"identifiers":{}}`, tables: true},
		{name: "table identifier is missing namespace", response: `{"identifiers":[{"name":"table"}]}`, tables: true},
		{name: "table identifier names another namespace", response: `{"identifiers":[{"namespace":["other"],"name":"table"}]}`, tables: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(test.response))
			}))
			defer server.Close()
			client, err := newRemote(config.Config{
				IcebergCatalogURL:      server.URL,
				IcebergCatalogAuthType: "token",
				IcebergCatalogToken:    "token",
				IcebergCatalogPathMode: config.IcebergCatalogPathModeWarehouse,
			})
			if err != nil {
				t.Fatal(err)
			}
			remote := &remoteCoordinatorClient{client: client}
			if test.tables {
				_, err = remote.listTables(t.Context(), "warehouse", "ns")
			} else {
				_, err = remote.listNamespaces(t.Context(), "warehouse")
			}
			if err == nil {
				t.Fatal("malformed remote collection was accepted as an empty list")
			}
		})
	}
}

func TestReconcileFingerprintDetectsMutableTableState(t *testing.T) {
	base := []coordinatorCatalogState{{
		ID: "catalog", Name: "bucket", TenantID: "tenant",
		Namespaces: []coordinatorNamespaceState{{
			ID: "namespace", Name: "ns", RemoteName: "tenant_namespace",
			Tables: []coordinatorTableState{{
				ID: "table", Name: "table", Location: "s3://one", Metadata: json.RawMessage(`{"version":1}`),
				ShardKey: "shard-a", ShardID: 1,
			}},
		}},
	}}
	changed := append([]coordinatorCatalogState(nil), base...)
	changed[0].Namespaces = append([]coordinatorNamespaceState(nil), base[0].Namespaces...)
	changed[0].Namespaces[0].Tables = append([]coordinatorTableState(nil), base[0].Namespaces[0].Tables...)
	changed[0].Namespaces[0].Tables[0].Location = "s3://two"
	if reconcileStateFingerprint(base) == reconcileStateFingerprint(changed) {
		t.Fatal("table mutation did not change reconciliation fingerprint")
	}
}
