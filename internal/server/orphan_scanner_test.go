package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
	storageapi "github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestAdminOrphanPhysicalKeyFormats(t *testing.T) {
	scanner := adminOrphanScanner{}
	name, version := scanner.splitPhysicalKey("folder/object/v1")
	if name != "folder/object" || version != "v1" || scanner.physicalKey(name, version) != "folder/object/v1" {
		t.Fatalf("slash key round trip = %q %q", name, version)
	}
	scanner.fileVersionSeparator = true
	name, version = scanner.splitPhysicalKey("folder/object-$v-v2")
	if name != "folder/object" || version != "v2" || scanner.physicalKey(name, version) != "folder/object-$v-v2" {
		t.Fatalf("file separator key round trip = %q %q", name, version)
	}
	if !isAdminOrphanSidecar("a/v.info") || !isAdminOrphanSidecar("a/v.meta") || isAdminOrphanSidecar("a/v") {
		t.Fatal("sidecar classification mismatch")
	}
}

func TestAdminOrphanTableNameIsInjectionSafe(t *testing.T) {
	scanner := adminOrphanScanner{}
	if err := scanner.useTable("storage._s3_remote_keys_123"); err != nil {
		t.Fatal(err)
	}
	if scanner.tableSQL != `"storage"."_s3_remote_keys_123"` {
		t.Fatalf("qualified table = %s", scanner.tableSQL)
	}
	for _, invalid := range []string{"_s3_remote_keys_123", "storage.objects;drop table storage.objects", "public._s3_remote_keys_123"} {
		if err := scanner.useTable(invalid); err == nil {
			t.Fatalf("accepted unsafe table name %q", invalid)
		}
	}
}

func TestAdminOrphanSnapshotRejectsTruncatedUnloggedCacheIntegration(t *testing.T) {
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
	store, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	scanner := &adminOrphanScanner{
		db: db, backend: store, tenant: "snapshot-" + uuid.NewString(), bucket: "bucket",
	}
	cutoff := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	if err := scanner.createAndSync(t.Context(), cutoff); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = scanner.drop(context.Background()) })

	stored, err := scanner.validateSnapshot(t.Context(), &cutoff)
	if err != nil || stored.UnixMicro() != cutoff.UnixMicro() {
		t.Fatalf("validate completed snapshot = %s, %v", stored, err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "truncate table "+scanner.tableSQL)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := scanner.validateSnapshot(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "invalidated") {
		t.Fatalf("validate truncated snapshot = %v, want invalidated error", err)
	}
}

func TestAdminOrphanScannerFileIntegration(t *testing.T) {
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

	root := t.TempDir()
	store, err := blob.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	tenant := "orphan-" + uuid.NewString()
	bucket := "orphan-" + uuid.NewString()
	const encryptionKey = "orphan-scanner-integration-key"
	encrypt := func(value string) string {
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into public.tenants
			(id,anon_key,database_url,jwt_secret,service_key)
			values($1,$2,$3,$4,$5)`, tenant, encrypt("anon"), encrypt(databaseURL), encrypt("jwt"), encrypt("service")); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,version,metadata,created_at)
			values($1,'matched','v-match','{"size":5}',now()-interval '2 hours'),
			      ($1,'db-old','v-db-old','{"contentLength":6}',now()-interval '2 hours'),
			      ($1,'db-new','v-db-new','{"size":7}',now())`, bucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(t.Context(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(t.Context(), `delete from pgboss_v10.job where data->'tenant'->>'ref'=$1`, tenant); err != nil {
				return err
			}
			if _, err := tx.Exec(t.Context(), "delete from storage.objects where bucket_id=$1", bucket); err != nil {
				return err
			}
			if _, err := tx.Exec(t.Context(), "delete from storage.buckets where id=$1", bucket); err != nil {
				return err
			}
			_, err := tx.Exec(t.Context(), "delete from public.tenants where id=$1", tenant)
			return err
		})
	})

	put := func(name, version, body string, old bool) {
		key := tenant + "/" + bucket + "/" + name + "/" + version
		if _, err := store.Put(t.Context(), key, strings.NewReader(body), int64(len(body)), "text/plain", nil); err != nil {
			t.Fatal(err)
		}
		if old {
			stamp := time.Now().Add(-2 * time.Hour)
			path := filepath.Join(root, filepath.FromSlash(key))
			if err := os.Chtimes(path, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path+".meta", stamp, stamp); err != nil {
				t.Fatal(err)
			}
		}
	}
	put("matched", "v-match", "match", true)
	put("s3-old", "v-s3-old", "orphan", true)
	put("s3-new", "v-s3-new", "new", false)

	cfg := config.Config{
		MultiTenant: true, DatabaseURL: databaseURL, EncryptionKey: encryptionKey,
		AdminAPIKeys: []string{"admin-key"}, StorageBackend: "file", StorageFileRoot: root,
		PGQueueEnabled: true, PGQueueRetryLimit: 3,
	}
	service := storageapi.New(db, store, "default")
	handler := NewAdmin(cfg, service).Handler()
	before := time.Now().Add(-30 * time.Minute).UTC().Format(time.RFC3339Nano)

	listRequest := httptest.NewRequest(http.MethodGet,
		"/tenants/"+tenant+"/buckets/"+bucket+"/orphan-objects?before="+before, nil)
	listRequest.Header.Set("apikey", "admin-key")
	listResponse := httptest.NewRecorder()
	handler.ServeHTTP(listResponse, listRequest)
	if listResponse.Code != http.StatusOK || !strings.HasPrefix(listResponse.Header().Get("Content-Type"), "application/x-ndjson") {
		t.Fatalf("list status=%d content-type=%q body=%s", listResponse.Code, listResponse.Header().Get("Content-Type"), listResponse.Body.String())
	}
	events := decodeAdminOrphanEvents(t, listResponse.Body.Bytes())
	assertAdminOrphanEvent(t, events, "s3Orphans", "s3-old", "v-s3-old")
	assertAdminOrphanEvent(t, events, "dbOrphans", "db-old", "v-db-old")
	assertNoAdminOrphan(t, events, "matched")
	assertNoAdminOrphan(t, events, "s3-new")
	assertNoAdminOrphan(t, events, "db-new")

	payload, _ := json.Marshal(map[string]any{
		"deleteDbKeys": true, "deleteS3Keys": true, "before": before,
	})
	deleteRequest := httptest.NewRequest(http.MethodDelete,
		"/tenants/"+tenant+"/buckets/"+bucket+"/orphan-objects", bytes.NewReader(payload))
	deleteRequest.Header.Set("apikey", "admin-key")
	deleteRequest.Header.Set("content-type", "application/json")
	deleteResponse := httptest.NewRecorder()
	handler.ServeHTTP(deleteResponse, deleteRequest)
	if deleteResponse.Code != http.StatusOK {
		t.Fatalf("delete status=%d body=%s", deleteResponse.Code, deleteResponse.Body.String())
	}
	deleteEvents := decodeAdminOrphanEvents(t, deleteResponse.Body.Bytes())
	assertAdminOrphanEvent(t, deleteEvents, "s3Orphans", "s3-old", "v-s3-old")
	assertAdminOrphanEvent(t, deleteEvents, "dbOrphans", "db-old", "v-db-old")

	originalPath := filepath.Join(root, tenant, bucket, "s3-old", "v-s3-old")
	if _, err := os.Stat(originalPath); err != nil {
		t.Fatalf("orphan was deleted before durable backup worker ran: %v", err)
	}
	if processed, err := queue.New(db, cfg).Drain(t.Context(), 100); err != nil || processed < 1 {
		t.Fatalf("drain backup queue = %d, %v", processed, err)
	}
	if _, err := os.Stat(originalPath); !os.IsNotExist(err) {
		t.Fatalf("old physical orphan still exists after backup worker: %v", err)
	}
	backupPath := filepath.Join(root, "__internal", tenant, bucket, "s3-old", "v-s3-old")
	if raw, err := os.ReadFile(backupPath); err != nil || string(raw) != "orphan" {
		t.Fatalf("physical orphan backup = %q, %v", raw, err)
	}
	if _, err := os.Stat(filepath.Join(root, tenant, bucket, "s3-new", "v-s3-new")); err != nil {
		t.Fatalf("new physical object was deleted: %v", err)
	}
	var names []string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(t.Context(), "select name from storage.objects where bucket_id=$1 order by name", bucket)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			names = append(names, name)
		}
		return rows.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(names, ",") != "db-new,matched" {
		t.Fatalf("remaining database objects = %v", names)
	}
}

type decodedAdminOrphanEvent struct {
	Event string              `json:"event"`
	Type  string              `json:"type"`
	Value []adminOrphanObject `json:"value"`
	Error json.RawMessage     `json:"error"`
}

func decodeAdminOrphanEvents(t *testing.T, raw []byte) []decodedAdminOrphanEvent {
	t.Helper()
	events := []decodedAdminOrphanEvent{}
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		var event decodedAdminOrphanEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			t.Fatalf("decode NDJSON %q: %v", scanner.Text(), err)
		}
		if event.Event == "error" {
			t.Fatalf("scanner returned stream error: %s", event.Error)
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return events
}

func assertAdminOrphanEvent(t *testing.T, events []decodedAdminOrphanEvent, kind, name, version string) {
	t.Helper()
	for _, event := range events {
		for _, object := range event.Value {
			if event.Event == "data" && event.Type == kind && object.Name == name && object.Version == version {
				return
			}
		}
	}
	t.Fatalf("missing %s %s/%s in %#v", kind, name, version, events)
}

func assertNoAdminOrphan(t *testing.T, events []decodedAdminOrphanEvent, name string) {
	t.Helper()
	for _, event := range events {
		for _, object := range event.Value {
			if object.Name == name {
				t.Fatalf("unexpected orphan %s in %#v", name, events)
			}
		}
	}
}
