package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

func TestExternalQueueDatabaseRoutesTenantJobsIntegration(t *testing.T) {
	controlDB, controlURL := newDisposableTenantQueueDatabase(t, "external_control")
	tenantDB, tenantURL := newDisposableTenantQueueDatabase(t, "external_tenant")
	queueObserver, queueURL := newDisposableTenantQueueDatabase(t, "external_queue")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}
	if err := tenantDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap tenant database: %v", err)
	}

	received := make(chan webhookJob, 8)
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var envelope struct {
			Event  webhookEvent `json:"event"`
			Tenant struct {
				Ref string `json:"ref"`
			} `json:"tenant"`
		}
		if err := decodeJSONBody(r.Body, &envelope); err != nil {
			t.Errorf("decode webhook: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		job := webhookJob{Event: envelope.Event}
		job.Tenant.Ref = envelope.Tenant.Ref
		received <- job
		w.WriteHeader(http.StatusNoContent)
	}))
	defer webhook.Close()

	const (
		tenantID      = "external-queue-tenant"
		encryptionKey = "external-queue-integration-key"
		bucketID      = "external-empty"
	)
	encrypt := func(value string) string {
		t.Helper()
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(
  id,anon_key,database_url,jwt_secret,service_key,migrations_status,
  feature_vector_buckets,feature_vector_buckets_max_buckets,feature_vector_buckets_max_indexes
)
values($1,$2,$3,$4,$5,'PENDING',true,10,10)`, tenantID, encrypt("anon"), encrypt(tenantURL), encrypt("jwt"), encrypt("service"))
		return err
	}); err != nil {
		t.Fatalf("insert control tenant: %v", err)
	}
	versions := []string{"external-v1", "external-v2"}
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucketID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,created_at)
values($1,'first.txt',$2,now()-interval '1 minute'),
      ($1,'second.txt',$3,now()-interval '1 minute')`, bucketID, versions[0], versions[1])
		return err
	}); err != nil {
		t.Fatalf("seed tenant objects: %v", err)
	}

	cfg := config.Config{
		DatabaseURL:                  controlURL,
		PGQueueConnectionURL:         queueURL,
		DBBootstrapOnStartup:         true,
		MultiTenant:                  true,
		EncryptionKey:                encryptionKey,
		PGQueueEnabled:               true,
		PGQueuePollInterval:          10 * time.Millisecond,
		PGQueueRetryLimit:            3,
		PGQueueTenantBatchSize:       2,
		PGQueueTenantJobLimit:        16,
		PGQueueTenantConnectTimeout:  2 * time.Second,
		WebhookURL:                   webhook.URL,
		StorageBackend:               "file",
		StorageFileRoot:              t.TempDir(),
		StorageS3Region:              "us-east-1",
		TenantID:                     "default",
		VectorBucketProvider:         string(vector.BackendPGVector),
		VectorStoreMigrationsEnabled: true,
	}
	queueDB, closeQueueDB, err := OpenConfiguredDatabase(t.Context(), controlDB, cfg)
	if err != nil {
		t.Fatalf("open configured queue database: %v", err)
	}
	defer closeQueueDB()
	if err := queueObserver.RequireQueueReady(t.Context()); err != nil {
		t.Fatalf("dedicated queue schema was not prepared: %v", err)
	}
	q := NewWithQueueDatabase(controlDB, queueDB, cfg)
	if !q.externalQueue {
		t.Fatal("configured queue database was not recognized as external")
	}
	scanCtx, cancelScan := context.WithCancel(t.Context())
	tenantScanDone := make(chan error, 1)
	go func() { tenantScanDone <- q.RunTenantDataPlane(scanCtx) }()
	select {
	case scanErr := <-tenantScanDone:
		if scanErr != nil {
			t.Fatalf("external tenant data-plane guard: %v", scanErr)
		}
	case <-time.After(250 * time.Millisecond):
		cancelScan()
		<-tenantScanDone
		t.Fatal("external queue attempted to scan tenant-local pg-boss databases")
	}
	cancelScan()

	store, err := blob.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for index, name := range []string{"first.txt", "second.txt"} {
		key := queueObjectKey(cfg, tenantID, bucketID, name, versions[index])
		if _, err := store.Put(t.Context(), key, bytes.NewBufferString(name), int64(len(name)), "text/plain", nil); err != nil {
			t.Fatalf("seed blob %s: %v", name, err)
		}
	}
	if queued, err := q.EnqueueEmptyBucket(t.Context(), storage.EmptyBucketEvent{TenantID: tenantID, BucketID: bucketID, Before: time.Now().UTC()}); err != nil || !queued {
		t.Fatalf("enqueue external empty bucket: queued=%v err=%v", queued, err)
	}
	if err := q.EnqueueLifecycle(t.Context(), storage.LifecycleEvent{Type: "ObjectCreated:Post", TenantID: tenantID, BucketID: bucketID, Name: "queued.txt", Version: "queued-v1"}); err != nil {
		t.Fatalf("enqueue external webhook: %v", err)
	}
	if err := q.EnqueueTenantMigration(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("enqueue external tenant migration: %v", err)
	}
	if err := q.EnqueueSyncIcebergCatalogIDs(t.Context()); err != nil {
		t.Fatalf("enqueue external Iceberg ID sync: %v", err)
	}

	assertTotalQueueJobs(t, controlDB, 0)
	assertTotalQueueJobs(t, tenantDB, 0)
	for iteration := 0; iteration < 20; iteration++ {
		processed, err := q.Drain(t.Context(), 100)
		if err != nil {
			t.Fatalf("drain external queue: %v", err)
		}
		if processed == 0 {
			break
		}
		if iteration == 19 {
			t.Fatal("external queue did not drain")
		}
	}

	var remaining int
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1`, bucketID).Scan(&remaining)
	}); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("tenant empty bucket left %d metadata rows", remaining)
	}
	for index, name := range []string{"first.txt", "second.txt"} {
		key := queueObjectKey(cfg, tenantID, bucketID, name, versions[index])
		if body, _, err := store.Get(t.Context(), key); err == nil {
			_ = body.Close()
			t.Fatalf("blob %s was not deleted by external worker", name)
		}
	}
	var migrationVersion, migrationStatus string
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(migrations_version,''),coalesce(migrations_status,'') from public.tenants where id=$1`, tenantID).Scan(&migrationVersion, &migrationStatus)
	}); err != nil {
		t.Fatal(err)
	}
	if migrationVersion != database.CurrentBootstrapVersion || migrationStatus != "COMPLETED" {
		t.Fatalf("tenant migration state = %q/%q", migrationVersion, migrationStatus)
	}
	runtimeVector := vector.NewWithOptions(tenantDB, vector.Options{
		Backend:         vector.BackendPGVector,
		TenantID:        tenantID,
		StoreMigrations: false,
		VectorDB:        tenantDB,
		CoordinationDB:  tenantDB,
		MultiTenant:     true,
	})
	if err := runtimeVector.Ready(t.Context()); err != nil {
		t.Fatalf("progressive migration completed without runtime-ready pgvector schema: %v", err)
	}
	assertTotalQueueJobs(t, controlDB, 0)
	assertTotalQueueJobs(t, tenantDB, 0)
	if completed := queueJobCount(t, queueObserver, TenantMigrationQueueName, "completed"); completed != 1 {
		t.Fatalf("external completed migration jobs = %d, want 1", completed)
	}
	if completed := queueJobCount(t, queueObserver, SyncIcebergCatalogIDsQueueName, "completed"); completed != 1 {
		t.Fatalf("external completed Iceberg sync jobs = %d, want 1", completed)
	}
	if completed := queueJobCount(t, queueObserver, ObjectAdminDeleteAllBeforeQueueName, "completed"); completed != 1 {
		t.Fatalf("external completed empty-bucket jobs = %d, want 1", completed)
	}
	if completed := queueJobCount(t, queueObserver, ObjectAdminDeleteQueueName, "completed"); completed != 2 {
		t.Fatalf("external completed object-delete jobs = %d, want 2", completed)
	}
	if completed := queueJobCount(t, queueObserver, WebhookQueueName, "completed"); completed != 3 {
		t.Fatalf("external completed webhook jobs = %d, want 3", completed)
	}
	select {
	case job := <-received:
		if job.Tenant.Ref != tenantID {
			t.Fatalf("webhook tenant = %q", job.Tenant.Ref)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("external webhook was not delivered")
	}
}

func TestSyncCatalogMigrationDoesNotCompleteWhenPGVectorProvisionFailsIntegration(t *testing.T) {
	controlDB, controlURL := newDisposableTenantQueueDatabase(t, "sync_vector_control")
	tenantDB, tenantURL := newDisposableTenantQueueDatabase(t, "sync_vector_tenant")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tenantDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A pre-existing foreign-owned schema is an operational integrity failure.
	// StoreMigrations may install the extension, but Ready must fail closed and
	// the sync-catalog migration path must not publish COMPLETED.
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `create schema storage_vectors authorization pg_signal_backend`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	const (
		tenantID      = "sync-vector-failure-tenant"
		encryptionKey = "sync-vector-failure-key"
	)
	encrypt := func(value string) string {
		t.Helper()
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
insert into public.tenants(
  id,anon_key,database_url,jwt_secret,service_key,migrations_status,
  feature_vector_buckets,feature_vector_buckets_max_buckets,feature_vector_buckets_max_indexes
) values($1,$2,$3,$4,$5,'PENDING',true,10,10)`,
			tenantID, encrypt("anon"), encrypt(tenantURL), encrypt("jwt"), encrypt("service")); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(id,tenant_id,name) values($1,$2,'sync-vector-catalog')`, uuid.NewString(), tenantID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	q := New(controlDB, config.Config{
		DatabaseURL:                  controlURL,
		MultiTenant:                  true,
		EncryptionKey:                encryptionKey,
		VectorBucketProvider:         string(vector.BackendPGVector),
		VectorStoreMigrationsEnabled: true,
	})
	if err := q.runSyncIcebergCatalogIDs(t.Context(), Job{Data: json.RawMessage(`{"$version":"v1"}`)}); err == nil || !strings.Contains(err.Error(), "pgvector physical schema") {
		t.Fatalf("sync-catalog migration error = %v", err)
	}
	var status string
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(migrations_status,'') from public.tenants where id=$1`, tenantID).Scan(&status)
	}); err != nil {
		t.Fatal(err)
	}
	if status == "COMPLETED" || status != "FAILED" {
		t.Fatalf("sync-catalog published migration status %q after pgvector failure", status)
	}
}

func TestExternalQueueFailureIsReportedAfterMetadataCommitIntegration(t *testing.T) {
	metadataDB, _ := newDisposableTenantQueueDatabase(t, "external_failure_metadata")
	queueDB, _ := newDisposableTenantQueueDatabase(t, "external_failure_queue")
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := queueDB.BootstrapQueue(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		StorageBackend:    "file",
		StorageFileRoot:   t.TempDir(),
		TenantID:          "external-failure",
	}
	store, err := blob.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(metadataDB, store, cfg.TenantID)
	service.SetLifecycleEventSink(NewWithQueueDatabase(metadataDB, queueDB, cfg))
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role", "sub": "queue-test"}, Sub: "queue-test"}
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: "failure-bucket", Name: "failure-bucket"}); err != nil {
		t.Fatal(err)
	}
	oldObject, err := service.Upload(t.Context(), claims, "failure-bucket", "keep.txt", bytes.NewBufferString("keep"), 4, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	queueDB.Close()
	_, err = service.Upload(t.Context(), claims, "failure-bucket", "keep.txt", bytes.NewBufferString("new"), 3, "text/plain", "", true)
	if err == nil || !strings.Contains(err.Error(), "committed") {
		t.Fatalf("overwrite after queue failure error = %v, want explicit committed boundary", err)
	}
	var currentVersion string
	if queryErr := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select version from storage.objects where bucket_id='failure-bucket' and name='keep.txt'`).Scan(&currentVersion)
	}); queryErr != nil {
		t.Fatal(queryErr)
	}
	if currentVersion == "" || currentVersion == oldObject.Version {
		t.Fatalf("overwrite metadata version = %q, old = %q", currentVersion, oldObject.Version)
	}
	for label, version := range map[string]string{"old": oldObject.Version, "current": currentVersion} {
		body, _, getErr := store.Get(t.Context(), service.Key("failure-bucket", "keep.txt", version))
		if getErr != nil {
			t.Fatalf("%s blob was deleted after overwrite enqueue failure: %v", label, getErr)
		}
		_, _ = io.Copy(io.Discard, body)
		_ = body.Close()
	}

	err = service.DeleteObject(t.Context(), claims, "failure-bucket", "keep.txt")
	if err == nil || !strings.Contains(err.Error(), "metadata was deleted") {
		t.Fatalf("DeleteObject after queue failure error = %v, want explicit committed boundary", err)
	}
	var metadataRows int
	if queryErr := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id='failure-bucket' and name='keep.txt'`).Scan(&metadataRows)
	}); queryErr != nil {
		t.Fatal(queryErr)
	}
	if metadataRows != 0 {
		t.Fatalf("metadata rows after committed delete = %d, want 0", metadataRows)
	}
	body, _, getErr := store.Get(t.Context(), service.Key("failure-bucket", "keep.txt", currentVersion))
	if getErr != nil {
		t.Fatalf("current blob was deleted after enqueue failure: %v", getErr)
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}

func TestExternalQueueDatabaseFailsFastWithoutPremigrationIntegration(t *testing.T) {
	metadataDB, metadataURL := newDisposableTenantQueueDatabase(t, "external_gate_metadata")
	_, queueURL := newDisposableTenantQueueDatabase(t, "external_gate_queue")
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		DatabaseURL:          metadataURL,
		PGQueueConnectionURL: queueURL,
		PGQueueEnabled:       true,
		DBBootstrapOnStartup: false,
	}
	if _, closeQueue, err := OpenConfiguredDatabase(t.Context(), metadataDB, cfg); err == nil {
		closeQueue()
		t.Fatal("unmigrated external queue database passed the runtime readiness gate")
	}
	cfg.DBBootstrapOnStartup = true
	queueDB, closeQueue, err := OpenConfiguredDatabase(t.Context(), metadataDB, cfg)
	if err != nil {
		t.Fatalf("development queue bootstrap: %v", err)
	}
	closeQueue()
	if queueDB == metadataDB {
		t.Fatal("external queue URL unexpectedly reused metadata pool")
	}
	cfg.DBBootstrapOnStartup = false
	_, closeReadyQueue, err := OpenConfiguredDatabase(t.Context(), metadataDB, cfg)
	if err != nil {
		t.Fatalf("premigrated external queue failed runtime readiness: %v", err)
	}
	closeReadyQueue()
}

func assertTotalQueueJobs(t *testing.T, db *database.Pool, want int) {
	t.Helper()
	var got int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job`).Scan(&got)
	}); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("total queue jobs = %d, want %d", got, want)
	}
}

func decodeJSONBody(body io.Reader, value any) error {
	decoder := json.NewDecoder(body)
	return decoder.Decode(value)
}
