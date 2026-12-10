package storage_test

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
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

// This test installs temporary RLS policies and owns rows in the configured
// database. Point GO_STORAGE_TEST_DATABASE_URL at a disposable PostgreSQL
// database, never a shared environment.
func TestMoveCopyUploadConsistencyIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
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

	prefix := "move-atomic-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	owner := uuid.NewString()
	otherOwner := uuid.NewString()
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}
	otherClaims := auth.Claims{Role: "authenticated", Sub: otherOwner, Raw: map[string]any{"role": "authenticated", "sub": otherOwner}}
	sourceBucket := prefix + "-source"
	destinationBucket := prefix + "-destination"
	tenantID := prefix + "-tenant"

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
drop policy if exists go_storage_move_atomic_objects on storage.objects;
create policy go_storage_move_atomic_objects on storage.objects
  for all to authenticated
  using (bucket_id like 'move-atomic-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')
		  with check (bucket_id like 'move-atomic-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')`); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,owner,owner_id) values($1,$1,$3,$4),($2,$2,$3,$4)`, sourceBucket, destinationBucket, owner, owner)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(cleanupCtx, `delete from pgboss_v10.job where data->'tenant'->>'ref'=$1`, tenantID); err != nil {
				return err
			}
			if _, err := tx.Exec(cleanupCtx, `delete from storage.objects where bucket_id in ($1,$2)`, sourceBucket, destinationBucket); err != nil {
				return err
			}
			if _, err := tx.Exec(cleanupCtx, `delete from storage.buckets where id in ($1,$2)`, sourceBucket, destinationBucket); err != nil {
				return err
			}
			_, err := tx.Exec(cleanupCtx, `drop policy if exists go_storage_move_atomic_objects on storage.objects`)
			return err
		})
	})

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	q := queue.New(db, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3, WebhookURL: "http://127.0.0.1:1/hook"})
	service := storage.New(db, fileStore, tenantID)
	service.SetLifecycleEventSink(q)

	first, err := service.Upload(t.Context(), claims, sourceBucket, "upsert.txt", strings.NewReader("first"), 5, "text/plain", "no-cache", true)
	if err != nil {
		t.Fatalf("first upsert upload: %v", err)
	}
	if _, err := service.Upload(t.Context(), claims, sourceBucket, "upsert.txt", strings.NewReader("second"), 6, "text/plain", "no-cache", true); err != nil {
		t.Fatalf("overwrite upsert upload: %v", err)
	}
	if _, err := service.CopyObject(t.Context(), claims, sourceBucket, "upsert.txt", destinationBucket, "copied.txt", true, false, nil); err != nil {
		t.Fatalf("copy object: %v", err)
	}
	assertLifecycleCount(t, db, tenantID, "upsert.txt", "ObjectCreated:Post", 1)
	assertLifecycleCount(t, db, tenantID, "upsert.txt", "ObjectCreated:Put", 1)
	assertLifecycleCount(t, db, tenantID, "copied.txt", "ObjectCreated:Copy", 1)
	if first.ID == "" {
		t.Fatal("initial upload returned an empty object ID")
	}

	moving, err := service.Upload(t.Context(), claims, sourceBucket, "moving.txt", strings.NewReader("move me"), 7, "text/plain", "no-cache", false)
	if err != nil {
		t.Fatalf("upload move source: %v", err)
	}
	moved, err := service.MoveObject(t.Context(), claims, sourceBucket, "moving.txt", destinationBucket, "moved.txt")
	if err != nil {
		t.Fatalf("move object: %v", err)
	}
	if moved.ID != moving.ID {
		t.Fatalf("move changed object ID from %q to %q", moving.ID, moved.ID)
	}
	assertObjectLocation(t, db, moving.ID, destinationBucket, "moved.txt", moved.Version)
	assertLifecycleCount(t, db, tenantID, "moving.txt", "ObjectRemoved:Move", 1)
	assertLifecycleCount(t, db, tenantID, "moved.txt", "ObjectCreated:Move", 1)
	assertMoveOldObject(t, db, tenantID, sourceBucket, "moving.txt", moving.Version)
	assertDeleteJob(t, db, tenantID, sourceBucket, "moving.txt", moving.Version, 1)

	unauthorizedVersion := uuid.NewString()
	if err := putObjectRow(t, db, fileStore, service, sourceBucket, "unauthorized.txt", otherOwner, unauthorizedVersion, "secret"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.MoveObject(t.Context(), claims, sourceBucket, "unauthorized.txt", destinationBucket, "must-not-exist.txt"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("unauthorized move error = %v, want ErrNotFound", err)
	}
	if _, err := service.MoveObject(t.Context(), otherClaims, sourceBucket, "unauthorized.txt", destinationBucket, "authorized-other.txt"); err != nil {
		t.Fatalf("owner move after denied attempt: %v", err)
	}

	conflictSourceVersion := uuid.NewString()
	if err := putObjectRow(t, db, fileStore, service, sourceBucket, "conflict-source.txt", owner, conflictSourceVersion, "conflict"); err != nil {
		t.Fatal(err)
	}
	conflictStore := &insertDestinationOnPutStore{
		Store: fileStore,
		onPut: func(candidateKey string) error {
			return db.Super(t.Context(), func(tx pgx.Tx) error {
				_, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata) values($1,$2,$3,$4,$5,'{"size":1}'::jsonb)`,
					destinationBucket, "raced.txt", owner, owner, uuid.NewString())
				return err
			})
		},
	}
	conflictService := storage.New(db, conflictStore, tenantID)
	conflictService.SetLifecycleEventSink(q)
	if _, err := conflictService.MoveObject(t.Context(), claims, sourceBucket, "conflict-source.txt", destinationBucket, "raced.txt"); !errors.Is(err, storage.ErrExists) {
		t.Fatalf("raced destination move error = %v, want ErrExists", err)
	}
	if conflictStore.candidateVersion == "" {
		t.Fatal("conflict backend did not capture candidate version")
	}
	assertObjectLocation(t, db, "", sourceBucket, "conflict-source.txt", conflictSourceVersion)
	assertDeleteJob(t, db, tenantID, destinationBucket, "raced.txt", conflictStore.candidateVersion, 1)
}

type insertDestinationOnPutStore struct {
	blob.Store
	once             sync.Once
	onPut            func(string) error
	candidateVersion string
	callbackErr      error
}

func (s *insertDestinationOnPutStore) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string, metadata map[string]string) (string, error) {
	etag, err := s.Store.Put(ctx, key, body, size, contentType, metadata)
	if err != nil {
		return "", err
	}
	s.once.Do(func() {
		parts := strings.Split(key, "/")
		s.candidateVersion = parts[len(parts)-1]
		s.callbackErr = s.onPut(key)
	})
	return etag, s.callbackErr
}

func putObjectRow(t *testing.T, db *database.Pool, fileStore *blob.FileStore, service *storage.Service, bucket, name, owner, version, contents string) error {
	t.Helper()
	if _, err := fileStore.Put(t.Context(), service.Key(bucket, name, version), strings.NewReader(contents), int64(len(contents)), "text/plain", map[string]string{"version": version}); err != nil {
		return err
	}
	return db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata) values($1,$2,$3,$4,$5,$6)`,
			bucket, name, owner, owner, version, []byte(`{"size":7,"mimetype":"text/plain"}`))
		return err
	})
}

func assertLifecycleCount(t *testing.T, db *database.Pool, tenantID, name, eventType string, want int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job where name='webhooks' and data->'tenant'->>'ref'=$1 and data->'event'->>'type'=$2 and data->'event'->'payload'->>'name'=$3`, tenantID, eventType, name).Scan(&got); err != nil {
			return err
		}
		if got != want {
			t.Fatalf("%s lifecycle count for %s = %d, want %d", eventType, name, got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertMoveOldObject(t *testing.T, db *database.Pool, tenantID, bucket, name, version string) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job where name='webhooks' and data->'tenant'->>'ref'=$1 and data->'event'->>'type'='ObjectCreated:Move' and data->'event'->'payload'->'oldObject' @> jsonb_build_object('bucketId',$2::text,'name',$3::text,'version',$4::text)`, tenantID, bucket, name, version).Scan(&got); err != nil {
			return err
		}
		if got != 1 {
			t.Fatalf("ObjectCreated:Move oldObject match count = %d, want 1", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertDeleteJob(t *testing.T, db *database.Pool, tenantID, bucket, name, version string, want int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job where name='object:admin:delete' and data->'tenant'->>'ref'=$1 and data->>'bucketId'=$2 and data->>'name'=$3 and data->>'version'=$4`, tenantID, bucket, name, version).Scan(&got); err != nil {
			return err
		}
		if got != want {
			t.Fatalf("delete job for %s/%s/%s = %d, want %d", bucket, name, version, got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertObjectLocation(t *testing.T, db *database.Pool, id, bucket, name, version string) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var gotID, gotBucket, gotName, gotVersion string
		query := `select id::text,bucket_id,name,version from storage.objects where bucket_id=$1 and name=$2`
		if err := tx.QueryRow(t.Context(), query, bucket, name).Scan(&gotID, &gotBucket, &gotName, &gotVersion); err != nil {
			return err
		}
		if (id != "" && gotID != id) || gotBucket != bucket || gotName != name || gotVersion != version {
			t.Fatalf("object location = %s %s/%s@%s, want %s %s/%s@%s", gotID, gotBucket, gotName, gotVersion, id, bucket, name, version)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

var _ blob.Store = (*insertDestinationOnPutStore)(nil)
