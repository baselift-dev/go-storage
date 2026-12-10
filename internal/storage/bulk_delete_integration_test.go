package storage_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestBulkDeleteMissingRLSAndSameDatabaseOutboxIntegration(t *testing.T) {
	db := openBulkDeleteTestDatabase(t)
	tenantID := "bulk-delete-rls-tenant"
	bucket := "bulk-delete-rls-" + compactUUID()
	cleanupBulkDeleteBucket(t, db, tenantID, bucket)

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
drop policy if exists go_storage_bulk_delete_objects on storage.objects;
create policy go_storage_bulk_delete_objects on storage.objects
  for all to authenticated
  using (bucket_id like 'bulk-delete-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')
  with check (bucket_id like 'bulk-delete-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, err := tx.Exec(context.Background(), `drop policy if exists go_storage_bulk_delete_objects on storage.objects`)
			return err
		})
	})

	owner := uuid.NewString()
	other := uuid.NewString()
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}
	root := t.TempDir()
	fileStore, err := blob.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		WebhookURL:        "http://127.0.0.1:1/storage-hook",
		StorageBackend:    "file",
		StorageFileRoot:   root,
		StorageS3Region:   "us-east-1",
		TenantID:          tenantID,
	}
	service := storage.New(db, fileStore, tenantID)
	q := queue.New(db, cfg)
	service.SetLifecycleEventSink(q)

	versions := map[string]string{
		"existing-a": uuid.NewString(),
		"existing-b": uuid.NewString(),
		"hidden":     uuid.NewString(),
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata)
values($1,'existing-a',$2::uuid,$2::text,$3,'{"marker":"a"}'::jsonb),
      ($1,'existing-b',$2::uuid,$2::text,$4,'{"marker":"b"}'::jsonb),
      ($1,'hidden',$5::uuid,$5::text,$6,'{"marker":"hidden"}'::jsonb)`,
			bucket, owner, versions["existing-a"], versions["existing-b"], other, versions["hidden"])
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for name, version := range versions {
		putBulkDeleteBlob(t, fileStore, service.Key(bucket, name, version), name)
	}

	deleted, err := service.DeleteObjects(t.Context(), claims, bucket, []string{"existing-a", "missing", "hidden", "existing-b", "existing-a"})
	if err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}
	if got := objectNames(deleted); strings.Join(got, ",") != "existing-a,existing-b" {
		t.Fatalf("deleted names = %v, want existing-a/existing-b", got)
	}
	if deleted[0].Version != versions["existing-a"] || deleted[0].Metadata["marker"] != "a" ||
		deleted[1].Version != versions["existing-b"] || deleted[1].Metadata["marker"] != "b" {
		t.Fatalf("returned objects did not preserve version/metadata: %#v", deleted)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var remaining []string
		rows, err := tx.Query(t.Context(), `select name from storage.objects where bucket_id=$1 order by name`, bucket)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			remaining = append(remaining, name)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if strings.Join(remaining, ",") != "hidden" {
			t.Fatalf("remaining metadata = %v, want hidden only", remaining)
		}
		var deleteJobs, lifecycleJobs int
		if err := tx.QueryRow(t.Context(), `
select count(*)::int from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2 and data->>'bucketId'=$3`,
			queue.ObjectAdminDeleteQueueName, tenantID, bucket).Scan(&deleteJobs); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `
select count(*)::int from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2
  and data->'event'->>'type'='ObjectRemoved:Delete'
  and data->'event'->'payload'->>'bucketId'=$3
  and data->'event'->'payload'->'metadata' ? 'marker'`,
			queue.WebhookQueueName, tenantID, bucket).Scan(&lifecycleJobs); err != nil {
			return err
		}
		if deleteJobs != 2 || lifecycleJobs != 2 {
			t.Fatalf("outbox jobs = cleanup:%d lifecycle:%d, want 2/2", deleteJobs, lifecycleJobs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// No remote operation occurred before the metadata/outbox commit.
	for _, name := range []string{"existing-a", "existing-b"} {
		assertBulkDeleteBlobExists(t, fileStore, service.Key(bucket, name, versions[name]))
	}
	assertBulkDeleteBlobExists(t, fileStore, service.Key(bucket, "hidden", versions["hidden"]))
}

func TestBulkDeleteMixedVersionPinsIntegration(t *testing.T) {
	db := openBulkDeleteTestDatabase(t)
	tenantID := "bulk-delete-version-tenant"
	bucket := "bulk-delete-version-" + compactUUID()
	cleanupBulkDeleteBucket(t, db, tenantID, bucket)
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(db, fileStore, tenantID)
	versions := seedBulkDeleteObjects(t, db, fileStore, service, bucket, []string{"stale", "pinned", "plain"})
	wrongVersion := uuid.NewString()
	pinnedVersion := versions["pinned"]
	deleted, err := service.DeleteObjectEntries(t.Context(), serviceClaims(), bucket, []storage.DeleteObjectEntry{
		{Name: "stale", VersionID: &wrongVersion},
		{Name: "pinned", VersionID: &pinnedVersion},
		{Name: "plain"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(objectNames(deleted), ","); got != "pinned,plain" {
		t.Fatalf("deleted names = %q, want pinned,plain", got)
	}
	assertBulkDeleteMetadataCount(t, db, bucket, 1)
	assertBulkDeleteBlobExists(t, fileStore, service.Key(bucket, "stale", versions["stale"]))
	for _, name := range []string{"pinned", "plain"} {
		assertBulkDeleteBlobMissing(t, fileStore, service.Key(bucket, name, versions[name]))
		assertBulkDeleteBlobMissing(t, fileStore, service.Key(bucket, name, versions[name])+".info")
	}
}

func TestBulkDeleteSameDatabaseQueueFailureRollsBackMetadataIntegration(t *testing.T) {
	db := openBulkDeleteTestDatabase(t)
	tenantID := "bulk-delete-rollback"
	bucket := "bulk-delete-rollback-" + compactUUID()
	cleanupBulkDeleteBucket(t, db, tenantID, bucket)
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(db, fileStore, tenantID)
	wantErr := errors.New("forced transactional outbox failure")
	service.SetLifecycleEventSink(&failingTransactionalBulkSink{err: wantErr})
	versions := seedBulkDeleteObjects(t, db, fileStore, service, bucket, []string{"a", "b"})

	deleted, err := service.DeleteObjects(t.Context(), serviceClaims(), bucket, []string{"a", "b"})
	if !errors.Is(err, wantErr) {
		t.Fatalf("DeleteObjects error = %v, want %v", err, wantErr)
	}
	if len(deleted) != 0 {
		t.Fatalf("deleted after rolled-back first batch = %#v", deleted)
	}
	assertBulkDeleteMetadataCount(t, db, bucket, 2)
	for name, version := range versions {
		assertBulkDeleteBlobExists(t, fileStore, service.Key(bucket, name, version))
	}
}

func TestBulkDeleteSameDatabaseRealQueueMidBatchFailureIsAtomicIntegration(t *testing.T) {
	db := openBulkDeleteTestDatabase(t)
	tenantID := "bulk-delete-trigger-" + compactUUID()
	bucket := "bulk-delete-trigger-" + compactUUID()
	cleanupBulkDeleteBucket(t, db, tenantID, bucket)
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		WebhookURL:        "http://127.0.0.1:1/storage-hook",
		StorageBackend:    "file",
		StorageFileRoot:   t.TempDir(),
		TenantID:          tenantID,
	}
	q := queue.New(db, cfg)
	// Prime both pg-boss partitions, then remove the priming jobs before the
	// trigger injects a failure at the second cleanup job.
	if queued, err := q.EnqueueBulkDelete(t.Context(), tenantID, []storage.Object{{BucketID: bucket, Name: "priming", Version: "v"}}); err != nil || !queued {
		t.Fatalf("prime queues: queued=%v err=%v", queued, err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `delete from pgboss_v10.job where data->'tenant'->>'ref'=$1`, tenantID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
create or replace function public.go_storage_fail_bulk_delete_job() returns trigger
language plpgsql as $$
begin
  if new.name='object:admin:delete'
     and new.data->'tenant'->>'ref' like 'bulk-delete-trigger-%'
     and new.data->>'name'='b' then
    raise exception 'forced second bulk queue insert failure';
  end if;
  return new;
end
$$;
drop trigger if exists go_storage_fail_bulk_delete_job on pgboss_v10.job;
create trigger go_storage_fail_bulk_delete_job
before insert on pgboss_v10.job for each row
execute function public.go_storage_fail_bulk_delete_job()`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, err := tx.Exec(context.Background(), `
drop trigger if exists go_storage_fail_bulk_delete_job on pgboss_v10.job;
drop function if exists public.go_storage_fail_bulk_delete_job()`)
			return err
		})
	})

	service := storage.New(db, fileStore, tenantID)
	service.SetLifecycleEventSink(q)
	versions := seedBulkDeleteObjects(t, db, fileStore, service, bucket, []string{"a", "b"})
	deleted, err := service.DeleteObjects(t.Context(), serviceClaims(), bucket, []string{"a", "b"})
	if err == nil || !strings.Contains(err.Error(), "forced second bulk queue insert failure") {
		t.Fatalf("DeleteObjects error = %v", err)
	}
	if len(deleted) != 0 {
		t.Fatalf("deleted after queue transaction rollback = %#v", deleted)
	}
	assertBulkDeleteMetadataCount(t, db, bucket, 2)
	for name, version := range versions {
		assertBulkDeleteBlobExists(t, fileStore, service.Key(bucket, name, version))
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var jobs int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job where data->'tenant'->>'ref'=$1`, tenantID).Scan(&jobs); err != nil {
			return err
		}
		if jobs != 0 {
			t.Fatalf("queue jobs after rolled-back batch = %d, want 0", jobs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBulkDeleteQueueDisabledPostCommitPathsIntegration(t *testing.T) {
	t.Run("success deletes blobs and emits lifecycle", func(t *testing.T) {
		db := openBulkDeleteTestDatabase(t)
		tenantID := "bulk-delete-no-queue-success"
		bucket := "bulk-delete-no-queue-" + compactUUID()
		cleanupBulkDeleteBucket(t, db, tenantID, bucket)
		fileStore, err := blob.NewFile(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		service := storage.New(db, fileStore, tenantID)
		requests := make(chan map[string]any, 2)
		webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer r.Body.Close()
			var body map[string]any
			if err := decodeBulkDeleteJSON(r.Body, &body); err != nil {
				t.Errorf("decode webhook: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			requests <- body
			w.WriteHeader(http.StatusNoContent)
		}))
		defer webhook.Close()
		service.SetLifecycleEventSink(queue.New(db, config.Config{
			PGQueueEnabled: false,
			WebhookURL:     webhook.URL,
		}))
		versions := seedBulkDeleteObjects(t, db, fileStore, service, bucket, []string{"a", "b"})

		deleted, err := service.DeleteObjects(t.Context(), serviceClaims(), bucket, []string{"a", "missing", "b"})
		if err != nil || strings.Join(objectNames(deleted), ",") != "a,b" {
			t.Fatalf("DeleteObjects = %v, %v", objectNames(deleted), err)
		}
		assertBulkDeleteMetadataCount(t, db, bucket, 0)
		for name, version := range versions {
			assertBulkDeleteBlobMissing(t, fileStore, service.Key(bucket, name, version))
			assertBulkDeleteBlobMissing(t, fileStore, service.Key(bucket, name, version)+".info")
		}
		for range 2 {
			select {
			case body := <-requests:
				event, _ := body["event"].(map[string]any)
				if event["type"] != "ObjectRemoved:Delete" {
					t.Fatalf("webhook event = %#v", body)
				}
			default:
				t.Fatal("missing synchronous lifecycle webhook")
			}
		}
	})

	t.Run("backend failure reports committed recovery state", func(t *testing.T) {
		db := openBulkDeleteTestDatabase(t)
		tenantID := "bulk-delete-backend-failure"
		bucket := "bulk-delete-backend-" + compactUUID()
		cleanupBulkDeleteBucket(t, db, tenantID, bucket)
		base, err := blob.NewFile(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		service := storage.New(db, base, tenantID)
		versions := seedBulkDeleteObjects(t, db, base, service, bucket, []string{"a", "b"})
		failing := &failDeleteStore{Store: base, failKey: service.Key(bucket, "b", versions["b"]), err: errors.New("backend unavailable")}
		service = storage.New(db, failing, tenantID)

		deleted, err := service.DeleteObjects(t.Context(), serviceClaims(), bucket, []string{"a", "b"})
		var committedErr *storage.BulkDeleteCommittedError
		if !errors.As(err, &committedErr) || !errors.Is(err, failing.err) {
			t.Fatalf("DeleteObjects error = %v, want committed backend error", err)
		}
		if strings.Join(objectNames(deleted), ",") != "a,b" || len(committedErr.Committed) != 2 ||
			strings.Join(objectNames(committedErr.PendingCleanup), ",") != "b" ||
			len(committedErr.PendingLifecycle) != 0 {
			t.Fatalf("committed recovery state = deleted:%v error:%+v", objectNames(deleted), committedErr)
		}
		assertBulkDeleteMetadataCount(t, db, bucket, 0)
		assertBulkDeleteBlobMissing(t, base, service.Key(bucket, "a", versions["a"]))
		assertBulkDeleteBlobExists(t, base, service.Key(bucket, "b", versions["b"]))
	})
}

func TestBulkDeleteUsesNativeBatchSizeIntegration(t *testing.T) {
	db := openBulkDeleteTestDatabase(t)
	tenantID := "bulk-delete-batches"
	bucket := "bulk-delete-batches-" + compactUUID()
	cleanupBulkDeleteBucket(t, db, tenantID, bucket)
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, storage.MaxObjectsPerDeleteBatch+1)
	for index := range names {
		names[index] = fmt.Sprintf("object-%04d", index)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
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
	recorder := &recordingTransactionalBulkSink{}
	service := storage.New(db, fileStore, tenantID)
	service.SetLifecycleEventSink(recorder)

	deleted, err := service.DeleteObjects(t.Context(), serviceClaims(), bucket, names)
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != len(names) || len(recorder.batches) != 2 ||
		len(recorder.batches[0]) != storage.MaxObjectsPerDeleteBatch || len(recorder.batches[1]) != 1 {
		t.Fatalf("deleted/batches = %d/%v", len(deleted), bulkDeleteBatchSizes(recorder.batches))
	}
	if deleted[0].Name != names[0] || deleted[len(deleted)-1].Name != names[len(names)-1] {
		t.Fatalf("result order changed: first=%q last=%q", deleted[0].Name, deleted[len(deleted)-1].Name)
	}

	// Validate all names before batch one commits.
	seedBulkDeleteObjects(t, db, fileStore, service, bucket, []string{"valid-again"})
	_, err = service.DeleteObjects(t.Context(), serviceClaims(), bucket, []string{"valid-again", "../invalid"})
	if err == nil {
		t.Fatal("invalid later name unexpectedly succeeded")
	}
	assertBulkDeleteMetadataCount(t, db, bucket, 1)
}

type failingTransactionalBulkSink struct{ err error }

func (s *failingTransactionalBulkSink) EnqueueLifecycle(context.Context, storage.LifecycleEvent) error {
	return nil
}

func (s *failingTransactionalBulkSink) EnqueueBulkDeleteTx(context.Context, pgx.Tx, string, []storage.Object) (bool, error) {
	return false, s.err
}

type recordingTransactionalBulkSink struct{ batches [][]storage.Object }

func (s *recordingTransactionalBulkSink) EnqueueLifecycle(context.Context, storage.LifecycleEvent) error {
	return nil
}

func (s *recordingTransactionalBulkSink) EnqueueBulkDeleteTx(_ context.Context, _ pgx.Tx, _ string, objects []storage.Object) (bool, error) {
	s.batches = append(s.batches, append([]storage.Object(nil), objects...))
	return true, nil
}

type failDeleteStore struct {
	blob.Store
	failKey string
	err     error
}

func (s *failDeleteStore) Delete(ctx context.Context, key string) error {
	if key == s.failKey {
		return s.err
	}
	return s.Store.Delete(ctx, key)
}

func openBulkDeleteTestDatabase(t *testing.T) *database.Pool {
	t.Helper()
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	return db
}

func cleanupBulkDeleteBucket(t *testing.T, db *database.Pool, tenantID, bucket string) {
	t.Helper()
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `
delete from pgboss_v10.job
where data->'tenant'->>'ref'=$1
  and (data->>'bucketId'=$2 or data->'event'->'payload'->>'bucketId'=$2)`, tenantID, bucket); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})
}

func seedBulkDeleteObjects(t *testing.T, db *database.Pool, fileStore blob.Store, service *storage.Service, bucket string, names []string) map[string]string {
	t.Helper()
	versions := make(map[string]string, len(names))
	for _, name := range names {
		versions[name] = uuid.NewString()
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1) on conflict do nothing`, bucket); err != nil {
			return err
		}
		for _, name := range names {
			if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
values($1,$2::text,$3,jsonb_build_object('name',$2::text))`, bucket, name, versions[name]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		putBulkDeleteBlob(t, fileStore, service.Key(bucket, name, versions[name]), name)
	}
	return versions
}

func putBulkDeleteBlob(t *testing.T, store blob.Store, key, value string) {
	t.Helper()
	if _, err := store.Put(t.Context(), key, strings.NewReader(value), int64(len(value)), "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(t.Context(), key+".info", strings.NewReader("info"), 4, "application/json", nil); err != nil {
		t.Fatal(err)
	}
}

func assertBulkDeleteMetadataCount(t *testing.T, db *database.Pool, bucket string, want int) {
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

func assertBulkDeleteBlobExists(t *testing.T, store blob.Store, key string) {
	t.Helper()
	body, _, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatalf("blob %q missing: %v", key, err)
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}

func assertBulkDeleteBlobMissing(t *testing.T, store blob.Store, key string) {
	t.Helper()
	body, _, err := store.Get(t.Context(), key)
	if err == nil {
		_ = body.Close()
		t.Fatalf("blob %q still exists", key)
	}
}

func objectNames(objects []storage.Object) []string {
	names := make([]string, len(objects))
	for index, object := range objects {
		names[index] = object.Name
	}
	return names
}

func bulkDeleteBatchSizes(batches [][]storage.Object) []int {
	sizes := make([]int, len(batches))
	for index, batch := range batches {
		sizes[index] = len(batch)
	}
	return sizes
}

func compactUUID() string { return strings.ReplaceAll(uuid.NewString(), "-", "") }

func serviceClaims() auth.Claims {
	return auth.Claims{Role: "service_role", Sub: "bulk-delete-owner", Raw: map[string]any{"role": "service_role", "sub": "bulk-delete-owner"}}
}

func decodeBulkDeleteJSON(reader io.Reader, value any) error {
	decoder := json.NewDecoder(reader)
	return decoder.Decode(value)
}
