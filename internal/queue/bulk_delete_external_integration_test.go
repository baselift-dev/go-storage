package queue

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestBulkDeleteExternalQueueProducerAndWorkerIntegration(t *testing.T) {
	metadataDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_metadata")
	queueDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_queue")
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := queueDB.BootstrapQueue(t.Context()); err != nil {
		t.Fatal(err)
	}

	received := make(chan webhookJob, 4)
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var job webhookJob
		if err := decodeJSONBody(r.Body, &job); err != nil {
			t.Errorf("decode lifecycle webhook: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- job
		w.WriteHeader(http.StatusNoContent)
	}))
	defer webhook.Close()

	const tenantID = "bulk-delete-external"
	bucket := "bulk-delete-external-bucket"
	root := t.TempDir()
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		WebhookURL:        webhook.URL,
		StorageBackend:    "file",
		StorageFileRoot:   root,
		StorageS3Region:   "us-east-1",
		TenantID:          tenantID,
	}
	store, err := blob.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(metadataDB, store, tenantID)
	q := NewWithQueueDatabase(metadataDB, queueDB, cfg)
	claims := bulkDeleteServiceClaims()
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	first, err := service.Upload(t.Context(), claims, bucket, "a", bytes.NewBufferString("a"), 1, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Upload(t.Context(), claims, bucket, "b", bytes.NewBufferString("b"), 1, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	// Native v1.60.29 permits legacy rows with NULL version, metadata and
	// timestamps. A separate versionless "legacy.info" object proves deleting
	// "legacy" does not mistake that logical object for a version sidecar.
	if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
alter table storage.objects alter column version drop not null;
alter table storage.objects alter column metadata drop not null;
alter table storage.objects alter column created_at drop not null;
alter table storage.objects alter column updated_at drop not null`); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata,created_at,updated_at)
values($1,'legacy',null,null,null,null),($1,'legacy.info',null,null,null,null)`, bucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"legacy", "legacy.info"} {
		key := service.Key(bucket, name, "")
		if _, err := store.Put(t.Context(), key, bytes.NewBufferString(name), int64(len(name)), "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}
	// The sink is intentionally set after seeding so only delete jobs are
	// measured below.
	service.SetLifecycleEventSink(q)

	deleted, err := service.DeleteObjects(t.Context(), claims, bucket, []string{"a", "missing", "legacy", "b"})
	if err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}
	if got := queueBulkDeleteObjectNames(deleted); strings.Join(got, ",") != "a,legacy,b" {
		t.Fatalf("deleted names = %v", got)
	}
	assertBulkDeleteMetadataRows(t, metadataDB, bucket, 1)
	assertTotalQueueJobs(t, metadataDB, 0)
	if got := queueJobCount(t, queueDB, ObjectAdminDeleteQueueName, "created"); got != 3 {
		t.Fatalf("external cleanup jobs = %d, want 3", got)
	}
	if got := queueJobCount(t, queueDB, WebhookQueueName, "created"); got != 3 {
		t.Fatalf("external lifecycle jobs = %d, want 3", got)
	}
	if err := queueDB.Super(t.Context(), func(tx pgx.Tx) error {
		var metadataJobs int
		if err := tx.QueryRow(t.Context(), `
select count(*)::int from pgboss_v10.job
where name=$1 and data->'event'->>'type'='ObjectRemoved:Delete'
  and data->'event'->'payload'->'metadata' ? 'size'`, WebhookQueueName).Scan(&metadataJobs); err != nil {
			return err
		}
		if metadataJobs != 2 {
			t.Fatalf("lifecycle jobs preserving metadata = %d, want 2", metadataJobs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for _, object := range []storage.Object{first, second} {
		assertQueueBulkDeleteBlobExists(t, store, service.Key(bucket, object.Name, object.Version))
	}
	assertQueueBulkDeleteBlobExists(t, store, service.Key(bucket, "legacy", ""))
	if processed, err := q.Drain(t.Context(), 10); err != nil || processed != 6 {
		t.Fatalf("external queue drain = %d, %v", processed, err)
	}
	for _, object := range []storage.Object{first, second} {
		assertQueueBulkDeleteBlobMissing(t, store, service.Key(bucket, object.Name, object.Version))
	}
	assertQueueBulkDeleteBlobMissing(t, store, service.Key(bucket, "legacy", ""))
	assertQueueBulkDeleteBlobExists(t, store, service.Key(bucket, "legacy.info", ""))
	if got := queueJobCount(t, queueDB, ObjectAdminDeleteQueueName, "completed"); got != 3 {
		t.Fatalf("completed cleanup jobs = %d, want 3", got)
	}
	if got := queueJobCount(t, queueDB, WebhookQueueName, "completed"); got != 3 {
		t.Fatalf("completed lifecycle jobs = %d, want 3", got)
	}
	seen := map[string]bool{}
	for range 3 {
		select {
		case job := <-received:
			if job.Tenant.Ref != tenantID || job.Event.Type != "ObjectRemoved:Delete" {
				t.Fatalf("unexpected webhook: %#v", job)
			}
			name, _ := job.Event.Payload["name"].(string)
			seen[name] = true
		default:
			t.Fatal("external lifecycle webhook was not delivered")
		}
	}
	if !seen["a"] || !seen["legacy"] || !seen["b"] {
		t.Fatalf("webhook objects = %v", seen)
	}
}

func TestBulkDeleteExternalQueueFailureReportsCommittedBoundaryIntegration(t *testing.T) {
	metadataDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_failure_metadata")
	queueProducer, queueURL := newDisposableTenantQueueDatabase(t, "bulk_delete_failure_queue")
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := queueProducer.BootstrapQueue(t.Context()); err != nil {
		t.Fatal(err)
	}
	queueObserver, err := database.Open(t.Context(), queueURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(queueObserver.Close)

	const tenantID = "bulk-delete-external-failure"
	const bucket = "bulk-delete-external-failure-bucket"
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		StorageBackend:    "file",
		StorageFileRoot:   t.TempDir(),
		TenantID:          tenantID,
	}
	store, err := blob.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(metadataDB, store, tenantID)
	q := NewWithQueueDatabase(metadataDB, queueProducer, cfg)
	claims := bulkDeleteServiceClaims()
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	first, err := service.Upload(t.Context(), claims, bucket, "a", bytes.NewBufferString("a"), 1, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Upload(t.Context(), claims, bucket, "b", bytes.NewBufferString("b"), 1, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	service.SetLifecycleEventSink(q)

	queueProducer.Close()
	deleted, err := service.DeleteObjects(t.Context(), claims, bucket, []string{"a", "b"})
	var committedErr *storage.BulkDeleteCommittedError
	if !errors.As(err, &committedErr) || !strings.Contains(err.Error(), "external queue enqueue") {
		t.Fatalf("DeleteObjects error = %v, want external committed boundary", err)
	}
	if strings.Join(queueBulkDeleteObjectNames(deleted), ",") != "a,b" ||
		len(committedErr.Committed) != 2 || len(committedErr.PendingCleanup) != 2 || len(committedErr.PendingLifecycle) != 0 ||
		committedErr.NextInputIndex != 2 || len(committedErr.UnprocessedNames) != 0 {
		t.Fatalf("committed recovery state = deleted:%v error:%+v", queueBulkDeleteObjectNames(deleted), committedErr)
	}
	assertBulkDeleteMetadataRows(t, metadataDB, bucket, 0)
	assertTotalQueueJobs(t, queueObserver, 0)
	for _, object := range []storage.Object{first, second} {
		assertQueueBulkDeleteBlobExists(t, store, service.Key(bucket, object.Name, object.Version))
	}
}

func TestBulkDeleteExternalQueueMidBatchInsertFailureRollsBackAllJobsIntegration(t *testing.T) {
	metadataDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_trigger_metadata")
	queueDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_trigger_queue")
	if err := queueDB.BootstrapQueue(t.Context()); err != nil {
		t.Fatal(err)
	}
	tenantID := "bulk-delete-external-trigger-tenant"
	cfg := config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3, WebhookURL: "http://127.0.0.1:1/storage-hook"}
	q := NewWithQueueDatabase(metadataDB, queueDB, cfg)
	objects := []storage.Object{
		{BucketID: "trigger-bucket", Name: "a", Version: "v-a", Metadata: map[string]any{"name": "a"}},
		{BucketID: "trigger-bucket", Name: "b", Version: "v-b", Metadata: map[string]any{"name": "b"}},
	}
	if queued, err := q.EnqueueBulkDelete(t.Context(), tenantID, objects[:1]); err != nil || !queued {
		t.Fatalf("prime external queues: queued=%v err=%v", queued, err)
	}
	if err := queueDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
delete from pgboss_v10.job;
create or replace function public.go_storage_fail_external_bulk_job() returns trigger
language plpgsql as $$
begin
  if new.name='object:admin:delete'
     and new.data->'tenant'->>'ref' like 'bulk-delete-external-trigger-%'
     and new.data->>'name'='b' then
    raise exception 'forced external second queue insert failure';
  end if;
  return new;
end
$$;
create trigger go_storage_fail_external_bulk_job
before insert on pgboss_v10.job for each row
execute function public.go_storage_fail_external_bulk_job()`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	queued, err := q.EnqueueBulkDelete(t.Context(), tenantID, objects)
	if err == nil || queued || !strings.Contains(err.Error(), "forced external second queue insert failure") {
		t.Fatalf("EnqueueBulkDelete = queued:%v err:%v", queued, err)
	}
	assertTotalQueueJobs(t, queueDB, 0)
}

func TestBulkDeleteExternalQueueSecondMetadataBatchFailureBoundaryIntegration(t *testing.T) {
	metadataDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_second_batch_metadata")
	queueDB, _ := newDisposableTenantQueueDatabase(t, "bulk_delete_second_batch_queue")
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := queueDB.BootstrapQueue(t.Context()); err != nil {
		t.Fatal(err)
	}
	const tenantID = "bulk-delete-external-second-batch"
	const bucket = "bulk-delete-external-second-batch-bucket"
	names := make([]string, storage.MaxObjectsPerDeleteBatch+1)
	for index := range names {
		names[index] = fmt.Sprintf("object-%04d", index)
	}
	if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,name,gen_random_uuid()::text,jsonb_build_object('ordinal',ordinality)
from unnest($2::text[]) with ordinality as input(name,ordinality)`, bucket, names)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		StorageBackend:    "file",
		StorageFileRoot:   t.TempDir(),
		TenantID:          tenantID,
	}
	store, err := blob.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	q := NewWithQueueDatabase(metadataDB, queueDB, cfg)
	if queued, err := q.EnqueueBulkDelete(t.Context(), tenantID, []storage.Object{{BucketID: bucket, Name: "priming", Version: "v"}}); err != nil || !queued {
		t.Fatalf("prime external queue: queued=%v err=%v", queued, err)
	}
	if err := queueDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `delete from pgboss_v10.job`); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
create or replace function public.go_storage_fail_second_bulk_batch() returns trigger
language plpgsql as $$
begin
  if new.name='object:admin:delete'
     and new.data->'tenant'->>'ref'='bulk-delete-external-second-batch'
     and new.data->>'name'='object-0500' then
    raise exception 'forced second metadata batch queue failure';
  end if;
  return new;
end
$$;
create trigger go_storage_fail_second_bulk_batch
before insert on pgboss_v10.job for each row
execute function public.go_storage_fail_second_bulk_batch()`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	service := storage.New(metadataDB, store, tenantID)
	service.SetLifecycleEventSink(q)

	deleted, err := service.DeleteObjects(t.Context(), bulkDeleteServiceClaims(), bucket, names)
	var committedErr *storage.BulkDeleteCommittedError
	if !errors.As(err, &committedErr) || !strings.Contains(err.Error(), "forced second metadata batch queue failure") {
		t.Fatalf("DeleteObjects error = %v", err)
	}
	if len(deleted) != len(names) || len(committedErr.Committed) != len(names) ||
		len(committedErr.PendingCleanup) != 1 || committedErr.PendingCleanup[0].Name != "object-0500" ||
		len(committedErr.PendingLifecycle) != 0 || committedErr.NextInputIndex != len(names) || len(committedErr.UnprocessedNames) != 0 {
		t.Fatalf("second-batch boundary = deleted:%d error:%+v", len(deleted), committedErr)
	}
	assertBulkDeleteMetadataRows(t, metadataDB, bucket, 0)
	if got := queueJobCount(t, queueDB, ObjectAdminDeleteQueueName, "created"); got != storage.MaxObjectsPerDeleteBatch {
		t.Fatalf("jobs committed before second-batch failure = %d, want %d", got, storage.MaxObjectsPerDeleteBatch)
	}
}

func bulkDeleteServiceClaims() auth.Claims {
	return auth.Claims{Role: "service_role", Sub: "bulk-delete-owner", Raw: map[string]any{"role": "service_role", "sub": "bulk-delete-owner"}}
}

func assertBulkDeleteMetadataRows(t *testing.T, db *database.Pool, bucket string, want int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1`, bucket).Scan(&got); err != nil {
			return err
		}
		if got != want {
			t.Fatalf("metadata rows = %d, want %d", got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertQueueBulkDeleteBlobExists(t *testing.T, store blob.Store, key string) {
	t.Helper()
	body, _, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatalf("blob %q missing: %v", key, err)
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}

func assertQueueBulkDeleteBlobMissing(t *testing.T, store blob.Store, key string) {
	t.Helper()
	body, _, err := store.Get(t.Context(), key)
	if err == nil {
		_ = body.Close()
		t.Fatalf("blob %q still exists", key)
	}
}

func queueBulkDeleteObjectNames(objects []storage.Object) []string {
	names := make([]string, len(objects))
	for index, object := range objects {
		names[index] = object.Name
	}
	return names
}
