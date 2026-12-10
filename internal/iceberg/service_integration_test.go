package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// These tests intentionally own rows in GO_STORAGE_TEST_DATABASE_URL. Use a
// disposable database; without that opt-in they remain fast unit-test skips.
func TestServiceRecoversAmbiguousRemoteTableMutationsIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	fixture := newSagaCatalogFixture()
	remote := httptest.NewServer(fixture)
	defer remote.Close()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	catalogName := "saga-catalog-" + suffix
	namespaceName := "namespace_" + suffix
	shard := "warehouse-" + suffix
	cfg := config.Config{
		TenantID:                   "default",
		IcebergEnabled:             true,
		IcebergCatalogURL:          remote.URL + "/v1",
		IcebergCatalogAuthType:     "token",
		IcebergCatalogToken:        "integration-token",
		IcebergCatalogPathMode:     config.IcebergCatalogPathModeStandard,
		IcebergShards:              []string{shard},
		IcebergMaxCatalogs:         100000,
		IcebergMaxNamespaces:       100000,
		IcebergMaxTables:           100000,
		IcebergBucketDetectionMode: config.IcebergBucketDetectionModeFullPath,
	}
	service := New(db, cfg)
	if err := service.Ready(); err != nil {
		t.Fatal(err)
	}
	if _, err := service.CreateCatalog(t.Context(), catalogName); err != nil {
		t.Fatal(err)
	}
	catalogRecord, err := service.findCatalog(t.Context(), catalogName, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanupSagaCatalog(t, db, catalogRecord.ID)
	createdNamespace, err := service.CreateNamespace(t.Context(), catalogName, namespaceName, nil)
	if err != nil {
		t.Fatal(err)
	}

	localCommitTable := "local_commit_table"
	restoreMutation := injectCommitAckLossOnce(service, errors.New("injected lost PostgreSQL COMMIT acknowledgement"))
	localCommittedCreate, err := service.CreateTable(t.Context(), catalogName, namespaceName, localCommitTable, map[string]any{"schema": map[string]any{"type": "struct", "fields": []any{}}})
	restoreMutation()
	if err != nil {
		t.Fatalf("create after lost local COMMIT acknowledgement: %v", err)
	}
	if localCommittedCreate.Metadata["table-uuid"] == "" {
		t.Fatal("locally committed create has no table UUID")
	}

	transportTable := "transport_table"
	fixture.disconnectNextCreate(transportTable)
	created, err := service.CreateTable(t.Context(), catalogName, namespaceName, transportTable, map[string]any{"schema": map[string]any{"type": "struct", "fields": []any{}}})
	if err != nil {
		t.Fatalf("adopt create after disconnected response: %v", err)
	}
	if created.Metadata["table-uuid"] == "" {
		t.Fatal("adopted create has no table UUID")
	}

	conflictTable := "conflict_table"
	fixture.putTable(createdNamespace.RemoteName, conflictTable)
	if _, err := service.CreateTable(t.Context(), catalogName, namespaceName, conflictTable, map[string]any{"schema": map[string]any{"type": "struct", "fields": []any{}}}); err != nil {
		t.Fatalf("adopt create after 409: %v", err)
	}

	tableID, _ := created.Metadata["table-uuid"].(string)
	requirements := []any{map[string]any{"type": "assert-table-uuid", "uuid": tableID}}
	transportUpdates := []any{map[string]any{"action": "set-properties", "updates": map[string]any{"transport": "recovered"}}}
	fixture.disconnectNextCommit(transportTable)
	committed, err := service.Commit(t.Context(), catalogName, namespaceName, transportTable, requirements, transportUpdates)
	if err != nil {
		t.Fatalf("commit after disconnected response: %v", err)
	}
	if committed.Metadata["properties"].(map[string]any)["transport"] != "recovered" {
		t.Fatalf("commit response metadata = %#v", committed.Metadata)
	}

	restoreMutation = injectCommitAckLossOnce(service, errors.New("injected lost PostgreSQL COMMIT acknowledgement"))
	localCommitted, err := service.Commit(t.Context(), catalogName, namespaceName, transportTable, requirements, []any{
		map[string]any{"action": "set-properties", "updates": map[string]any{"local-commit": "recovered"}},
	})
	restoreMutation()
	if err != nil {
		t.Fatalf("commit after lost local COMMIT acknowledgement: %v", err)
	}
	if localCommitted.Metadata["properties"].(map[string]any)["local-commit"] != "recovered" {
		t.Fatalf("local COMMIT recovery metadata = %#v", localCommitted.Metadata)
	}

	// Reproduce a previous process reaching the remote catalog but not updating
	// the local projection. The retry receives 409, loads the remote state and
	// proves the requested update is already present before accepting it.
	fixture.applyProperty(createdNamespace.RemoteName, transportTable, "retry", "recovered")
	fixture.conflictNextCommit(transportTable)
	retryUpdates := []any{map[string]any{"action": "set-properties", "updates": map[string]any{"retry": "recovered"}}}
	if _, err := service.Commit(t.Context(), catalogName, namespaceName, transportTable, requirements, retryUpdates); err != nil {
		t.Fatalf("commit retry after remote 409: %v", err)
	}
	local, err := service.findTable(t.Context(), catalogName, namespaceName, transportTable)
	if err != nil {
		t.Fatal(err)
	}
	if local.Metadata["properties"].(map[string]any)["retry"] != "recovered" {
		t.Fatalf("local projection was not repaired: %#v", local.Metadata)
	}
	if fixture.deleteCalls() != 0 {
		t.Fatalf("ambiguous failures triggered %d destructive remote compensations", fixture.deleteCalls())
	}

	// A pending table creation is durable ownership of the namespace even
	// before the local table projection exists. Dropping the namespace here
	// would strand a remote create completed by a crashed request.
	pendingNamespaceName := "pending_" + suffix
	if _, err := service.CreateNamespace(t.Context(), catalogName, pendingNamespaceName, nil); err != nil {
		t.Fatal(err)
	}
	var pendingNamespace namespaceRecord
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		catalog, err := service.findCatalogTx(t.Context(), tx, catalogName, false)
		if err != nil {
			return err
		}
		pendingNamespace, err = service.findNamespaceTx(t.Context(), tx, catalog.ID, pendingNamespaceName)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	pendingResource := TableResource{CatalogID: catalogRecord.ID, NamespaceID: pendingNamespace.ID, TableName: "pending_table"}
	pendingReservation, err := service.coordinator.ReserveTable(t.Context(), pendingResource)
	if err != nil {
		t.Fatal(err)
	}
	if err := service.DropNamespace(t.Context(), catalogName, pendingNamespaceName); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("DropNamespace() with pending table = %v, want ErrNotEmpty", err)
	}
	if err := service.coordinator.CancelReservation(t.Context(), pendingReservation.ID); err != nil {
		t.Fatal(err)
	}
	if err := service.DropNamespace(t.Context(), catalogName, pendingNamespaceName); err != nil {
		t.Fatalf("DropNamespace() after cancelling table reservation: %v", err)
	}

	// Mutate the local projection after the remote delete response but before
	// local finalization. A stale delete must not remove that newer generation.
	staleTable := "stale_delete_table"
	if _, err := service.CreateTable(t.Context(), catalogName, namespaceName, staleTable, map[string]any{"schema": map[string]any{"type": "struct", "fields": []any{}}}); err != nil {
		t.Fatal(err)
	}
	previousMutation := service.mutationTx
	service.mutationTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
		if err := db.Super(ctx, func(tx pgx.Tx) error {
			command, err := tx.Exec(ctx, `
update storage.iceberg_tables t
set metadata_cache=metadata_cache||'{"concurrent":true}'::jsonb,updated_at=now()
from storage.iceberg_namespaces n
where t.catalog_id=$1 and t.namespace_id=n.id and n.name=$2 and t.name=$3`, catalogRecord.ID, namespaceName, staleTable)
			if err != nil {
				return err
			}
			if command.RowsAffected() != 1 {
				return errors.New("failed to inject concurrent Iceberg projection change")
			}
			return nil
		}); err != nil {
			return err
		}
		return previousMutation(ctx, fn)
	}
	err = service.DeleteTable(t.Context(), catalogName, namespaceName, staleTable, false)
	service.mutationTx = previousMutation
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("DeleteTable() across projection change = %v, want ErrConflict", err)
	}
	if _, err := service.findTable(t.Context(), catalogName, namespaceName, staleTable); err != nil {
		t.Fatalf("stale delete removed newer local table: %v", err)
	}
}

func TestCatalogFactReconciliationIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	defer remote.Close()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	tenantID := "tenant-" + suffix
	cfg := config.Config{
		MultiTenant:            true,
		TenantID:               tenantID,
		IcebergEnabled:         true,
		IcebergCatalogURL:      remote.URL + "/v1",
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "integration-token",
		IcebergCatalogPathMode: config.IcebergCatalogPathModeStandard,
		IcebergShards:          []string{"warehouse-" + suffix},
		IcebergMaxCatalogs:     100000,
		IcebergMaxNamespaces:   100000,
		IcebergMaxTables:       100000,
	}
	service := NewTenant(db, db, cfg)
	if err := service.Ready(); err != nil {
		t.Fatal(err)
	}

	commitAckName := "commit-ack-" + suffix
	restoreMutation := injectCommitAckLossOnce(service, errors.New("injected lost control COMMIT acknowledgement"))
	if _, err := service.CreateCatalog(t.Context(), commitAckName); err != nil {
		restoreMutation()
		t.Fatalf("catalog create after lost control COMMIT acknowledgement: %v", err)
	}
	restoreMutation()
	commitAckRecord, err := service.findCatalog(t.Context(), commitAckName, false)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanupSagaCatalog(t, db, commitAckRecord.ID)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var tenantCatalogID string
		if err := tx.QueryRow(t.Context(), `select id::text from storage.buckets_analytics where name=$1 and deleted_at is null`, commitAckName).Scan(&tenantCatalogID); err != nil {
			return err
		}
		if tenantCatalogID != commitAckRecord.ID {
			return fmt.Errorf("tenant catalog ID = %s, want committed control ID %s", tenantCatalogID, commitAckRecord.ID)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	controlOnlyName := "control-only-" + suffix
	controlOnlyID := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(id,tenant_id,name) values($1,$2,$3)`, controlOnlyID, tenantID, controlOnlyName)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer cleanupSagaCatalog(t, db, controlOnlyID)
	if _, err := service.CreateCatalog(t.Context(), controlOnlyName); !errors.Is(err, ErrCatalogExists) {
		t.Fatalf("control-only retry error = %v, want ErrCatalogExists", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var tenantCatalogID string
		if err := tx.QueryRow(t.Context(), `select id::text from storage.buckets_analytics where name=$1 and deleted_at is null`, controlOnlyName).Scan(&tenantCatalogID); err != nil {
			return err
		}
		if tenantCatalogID != controlOnlyID {
			return fmt.Errorf("repaired tenant catalog ID = %s, want %s", tenantCatalogID, controlOnlyID)
		}
		return nil
	}); err != nil {
		t.Fatalf("control-only catalog was not repaired: %v", err)
	}

	tenantOnlyName := "tenant-only-" + suffix
	tenantOnlyID := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into storage.buckets_analytics(id,name) values($1,$2)`, tenantOnlyID, tenantOnlyName)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer cleanupSagaCatalog(t, db, tenantOnlyID)
	if _, matched, err := service.reconcileCatalogFacts(t.Context(), tenantOnlyName, tenantOnlyID, tenantOnlyID); err != nil || matched {
		t.Fatalf("tenant-only reconciliation = (matched=%v, err=%v)", matched, err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(t.Context(), `select exists(select 1 from storage.buckets_analytics where id=$1)`, tenantOnlyID).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return errors.New("positively orphaned tenant catalog was not compensated")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteCatalogCommitsControlIntentBeforeTenantProjectionIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	controlDB, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer controlDB.Close()
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	tenantDB, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}

	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer remote.Close()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	tenantID := "delete-intent-" + suffix
	catalogID := uuid.NewString()
	catalogName := "delete-intent-" + suffix
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(id,tenant_id,name) values($1,$2,$3)`, catalogID, tenantID, catalogName); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into storage.buckets_analytics(id,name) values($1,$2)`, catalogID, catalogName)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer cleanupSagaCatalog(t, controlDB, catalogID)

	cfg := config.Config{
		MultiTenant:            true,
		TenantID:               tenantID,
		PGQueueEnabled:         true,
		IcebergEnabled:         true,
		IcebergCatalogURL:      remote.URL + "/v1",
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "integration-token",
		IcebergCatalogPathMode: config.IcebergCatalogPathModeStandard,
		IcebergShards:          []string{"warehouse-" + suffix},
		IcebergMaxCatalogs:     100000,
		IcebergMaxNamespaces:   100000,
		IcebergMaxTables:       100000,
	}
	service := NewTenant(controlDB, tenantDB, cfg)
	sink := &recordingDeletionQueue{}
	service.SetDeletionQueue(sink)
	// Simulate the tenant database becoming unavailable immediately before the
	// request. The control database remains independent and must retain a
	// recoverable tombstone plus the transactional outbox intent.
	tenantDB.Close()
	if err := service.DeleteCatalog(t.Context(), catalogName); err != nil {
		t.Fatalf("DeleteCatalog() after tenant projection failure: %v", err)
	}
	if !sink.called {
		t.Fatal("DeleteCatalog() did not persist the deletion outbox intent")
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		var deleted bool
		if err := tx.QueryRow(t.Context(), `select deleted_at is not null from public.iceberg_catalogs where id=$1 and tenant_id=$2`, catalogID, tenantID).Scan(&deleted); err != nil {
			return err
		}
		if !deleted {
			return errors.New("control catalog was not durably tombstoned")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type recordingDeletionQueue struct {
	called bool
}

func (q *recordingDeletionQueue) EnqueueDeleteIcebergResourcesTx(ctx context.Context, tx pgx.Tx, tenantID, catalogID string) (bool, error) {
	if tx == nil || tenantID == "" || catalogID == "" {
		return false, errors.New("invalid deletion outbox intent")
	}
	if _, err := tx.Exec(ctx, "select 1"); err != nil {
		return false, err
	}
	q.called = true
	return true, nil
}

func (q *recordingDeletionQueue) EnqueueDeleteIcebergResources(context.Context, string, string) error {
	q.called = true
	return nil
}

func cleanupSagaCatalog(t *testing.T, db *database.Pool, catalogID string) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		prefix := icebergResourceKind + "::" + catalogID + "::%"
		if _, err := tx.Exec(t.Context(), `delete from public.shard_reservation where kind=$1 and resource_id like $2`, icebergResourceKind, prefix); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `update public.shard_slots set tenant_id=null,resource_id=null where resource_id like $1`, prefix); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `delete from public.iceberg_catalogs where id=$1`, catalogID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `delete from storage.buckets_analytics where id=$1`, catalogID)
		return err
	}); err != nil {
		t.Errorf("cleanup saga catalog %s: %v", catalogID, err)
	}
}

func injectCommitAckLossOnce(service *Service, injected error) func() {
	previous := service.mutationTx
	service.mutationTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
		if err := previous(ctx, fn); err != nil {
			return err
		}
		service.mutationTx = previous
		return injected
	}
	return func() { service.mutationTx = previous }
}

type sagaCatalogFixture struct {
	mu                    sync.Mutex
	tables                map[string]map[string]any
	disconnectCreate      map[string]bool
	disconnectCommit      map[string]bool
	conflictCommit        map[string]bool
	remoteDeleteCallCount int
}

func newSagaCatalogFixture() *sagaCatalogFixture {
	return &sagaCatalogFixture{
		tables:           map[string]map[string]any{},
		disconnectCreate: map[string]bool{},
		disconnectCommit: map[string]bool{},
		conflictCommit:   map[string]bool{},
	}
}

func (f *sagaCatalogFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer integration-token" {
		writeSagaError(w, http.StatusUnauthorized, "Unauthorized")
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) == 2 && parts[0] == "v1" && parts[1] == "namespaces" && r.Method == http.MethodPost {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if len(parts) < 4 || parts[0] != "v1" || parts[1] != "namespaces" || parts[3] != "tables" {
		writeSagaError(w, http.StatusNotFound, "NoSuchRoute")
		return
	}
	namespace := parts[2]
	if len(parts) == 4 && r.Method == http.MethodPost {
		var request map[string]any
		decoder := json.NewDecoder(r.Body)
		decoder.UseNumber()
		if err := decoder.Decode(&request); err != nil {
			writeSagaError(w, http.StatusBadRequest, "InvalidRequest")
			return
		}
		name, _ := request["name"].(string)
		key := namespace + "/" + name
		f.mu.Lock()
		_, exists := f.tables[key]
		if !exists {
			f.tables[key] = sagaTableResponse(namespace, name, 1)
		}
		disconnect := f.disconnectCreate[name]
		delete(f.disconnectCreate, name)
		response := f.tables[key]
		f.mu.Unlock()
		if exists {
			writeSagaError(w, http.StatusConflict, "AlreadyExistsException")
			return
		}
		if disconnect {
			disconnectSagaResponse(w)
			return
		}
		writeSagaJSON(w, response)
		return
	}
	if len(parts) != 5 {
		writeSagaError(w, http.StatusNotFound, "NoSuchRoute")
		return
	}
	name := parts[4]
	key := namespace + "/" + name
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		response, exists := f.tables[key]
		f.mu.Unlock()
		if !exists {
			writeSagaError(w, http.StatusNotFound, "NoSuchTableException")
			return
		}
		writeSagaJSON(w, response)
	case http.MethodPost:
		f.mu.Lock()
		response, exists := f.tables[key]
		conflict := f.conflictCommit[name]
		delete(f.conflictCommit, name)
		disconnect := f.disconnectCommit[name]
		delete(f.disconnectCommit, name)
		if exists && !conflict {
			response = cloneSagaJSON(response)
			metadata := response["metadata"].(map[string]any)
			properties, _ := metadata["properties"].(map[string]any)
			if properties == nil {
				properties = map[string]any{}
				metadata["properties"] = properties
			}
			var request struct {
				Updates []map[string]any `json:"updates"`
			}
			decoder := json.NewDecoder(r.Body)
			decoder.UseNumber()
			_ = decoder.Decode(&request)
			for _, update := range request.Updates {
				if update["action"] == "set-properties" {
					for property, value := range update["updates"].(map[string]any) {
						properties[property] = value
					}
				}
			}
			version := fixtureVersion(response) + 1
			metadata["last-updated-ms"] = json.Number(fmt.Sprintf("%d", version))
			response["metadata-location"] = fmt.Sprintf("s3://fixture/metadata/v%d.json", version)
			f.tables[key] = response
		}
		f.mu.Unlock()
		if !exists {
			writeSagaError(w, http.StatusNotFound, "NoSuchTableException")
			return
		}
		if conflict {
			writeSagaError(w, http.StatusConflict, "CommitFailedException")
			return
		}
		if disconnect {
			disconnectSagaResponse(w)
			return
		}
		writeSagaJSON(w, response)
	case http.MethodDelete:
		f.mu.Lock()
		f.remoteDeleteCallCount++
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		writeSagaError(w, http.StatusMethodNotAllowed, "MethodNotAllowed")
	}
}

func (f *sagaCatalogFixture) disconnectNextCreate(table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnectCreate[table] = true
}

func (f *sagaCatalogFixture) disconnectNextCommit(table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnectCommit[table] = true
}

func (f *sagaCatalogFixture) conflictNextCommit(table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conflictCommit[table] = true
}

func (f *sagaCatalogFixture) putTable(namespace, table string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tables[namespace+"/"+table] = sagaTableResponse(namespace, table, 1)
}

func (f *sagaCatalogFixture) applyProperty(namespace, table, name, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := namespace + "/" + table
	response := cloneSagaJSON(f.tables[key])
	metadata := response["metadata"].(map[string]any)
	properties := metadata["properties"].(map[string]any)
	properties[name] = value
	version := fixtureVersion(response) + 1
	metadata["last-updated-ms"] = json.Number(fmt.Sprintf("%d", version))
	response["metadata-location"] = fmt.Sprintf("s3://fixture/metadata/v%d.json", version)
	f.tables[key] = response
}

func (f *sagaCatalogFixture) deleteCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.remoteDeleteCallCount
}

func sagaTableResponse(namespace, table string, version int) map[string]any {
	return map[string]any{
		"metadata-location": fmt.Sprintf("s3://fixture/metadata/v%d.json", version),
		"metadata": map[string]any{
			"format-version":  json.Number("2"),
			"table-uuid":      uuid.NewString(),
			"location":        "s3://fixture--table-s3/" + namespace + "/" + table,
			"last-updated-ms": json.Number(fmt.Sprintf("%d", version)),
			"properties":      map[string]any{},
		},
	}
}

func fixtureVersion(response map[string]any) int {
	metadata := response["metadata"].(map[string]any)
	number, _ := metadata["last-updated-ms"].(json.Number)
	version, err := strconv.Atoi(number.String())
	if err != nil {
		return 1
	}
	return version
}

func cloneSagaJSON(value map[string]any) map[string]any {
	encoded, _ := json.Marshal(value)
	decoder := json.NewDecoder(strings.NewReader(string(encoded)))
	decoder.UseNumber()
	var result map[string]any
	_ = decoder.Decode(&result)
	return result
}

func writeSagaJSON(w http.ResponseWriter, value map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func writeSagaError(w http.ResponseWriter, status int, errorType string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": errorType, "type": errorType, "code": status}})
}

func disconnectSagaResponse(w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		panic("httptest response writer does not support hijacking")
	}
	connection, _, err := hijacker.Hijack()
	if err != nil {
		panic(err)
	}
	_ = connection.Close()
}
