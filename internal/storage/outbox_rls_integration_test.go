package storage_test

import (
	"context"
	"errors"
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

// This test owns policies and rows in GO_STORAGE_TEST_DATABASE_URL. Point it
// at a disposable database, never a shared development database.
func TestCallerRLSMutationsCanWriteInternalOutboxIntegration(t *testing.T) {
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

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
drop policy if exists go_storage_outbox_rls_buckets on storage.buckets;
drop policy if exists go_storage_outbox_rls_objects on storage.objects;
create policy go_storage_outbox_rls_buckets on storage.buckets
  for all to authenticated
  using (id like 'outbox-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')
  with check (id like 'outbox-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub');
create policy go_storage_outbox_rls_objects on storage.objects
  for all to authenticated
  using (bucket_id like 'outbox-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')
  with check (bucket_id like 'outbox-rls-%' and owner_id = current_setting('request.jwt.claims',true)::jsonb->>'sub')`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	prefix := "outbox-rls-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, err := tx.Exec(cleanupCtx, `
delete from pgboss_v10.job where data->'tenant'->>'ref'='outbox-rls-tenant';
delete from storage.objects where bucket_id like $1;
delete from storage.buckets where id like $1;
drop policy if exists go_storage_outbox_rls_objects on storage.objects;
drop policy if exists go_storage_outbox_rls_buckets on storage.buckets`, prefix+"%")
			return err
		})
	})

	owner := uuid.NewString()
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}
	other := uuid.NewString()
	otherClaims := auth.Claims{Role: "authenticated", Sub: other, Raw: map[string]any{"role": "authenticated", "sub": other}}

	// This is the production privilege boundary that originally broke the
	// operations below: application roles must never gain direct pg-boss access.
	err = db.WithScope(t.Context(), claims, "outbox-rls-tenant", func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `select count(*) from pgboss_v10.job`)
		return err
	})
	if err == nil {
		t.Fatal("authenticated unexpectedly has direct pg-boss access")
	}

	root := t.TempDir()
	fileStore, err := blob.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	q := queue.New(db, config.Config{
		PGQueueEnabled:    true,
		PGQueueRetryLimit: 3,
		WebhookURL:        "http://127.0.0.1:1/storage-hook",
	})
	service := storage.New(db, fileStore, "outbox-rls-tenant")
	service.SetLifecycleEventSink(q)

	objectBucket := prefix + "-objects"
	emptyBucket := prefix + "-empty"
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: objectBucket, Name: objectBucket}); err != nil {
		t.Fatalf("CreateBucket with authenticated RLS and queue: %v", err)
	}
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: emptyBucket, Name: emptyBucket}); err != nil {
		t.Fatalf("CreateBucket(empty) with authenticated RLS and queue: %v", err)
	}
	if err := service.DeleteBucket(t.Context(), claims, emptyBucket); err != nil {
		t.Fatalf("DeleteBucket with authenticated RLS and queue: %v", err)
	}

	name := "owned.txt"
	version := uuid.NewString()
	if _, err := fileStore.Put(t.Context(), service.Key(objectBucket, name, version), strings.NewReader("durable"), 7, "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata)
values($1,$2,$3,$4,$5,'{"size":7}'::jsonb)`, objectBucket, name, owner, owner, version)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := service.DeleteObject(t.Context(), otherClaims, objectBucket, name); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("unauthorized DeleteObject error = %v, want not found", err)
	}
	assertOutboxObjectState(t, db, objectBucket, name, 1, 0)

	if err := service.DeleteObject(t.Context(), claims, objectBucket, name); err != nil {
		t.Fatalf("DeleteObject with authenticated RLS and queue: %v", err)
	}
	assertOutboxObjectState(t, db, objectBucket, name, 0, 1)
	if body, _, err := fileStore.Get(t.Context(), service.Key(objectBucket, name, version)); err != nil {
		t.Fatalf("physical object was deleted before outbox worker: %v", err)
	} else {
		_ = body.Close()
	}

	// The bucket owner cannot see this other owner's row through the configured
	// object policy. DeleteBucket must inspect as the connection owner and must
	// not rely on an RLS-filtered count followed by FK CASCADE.
	hiddenName := "hidden.txt"
	hiddenVersion := uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata)
values($1,$2,$3,$4,$5,'{"size":1}'::jsonb)`, objectBucket, hiddenName, other, other, hiddenVersion)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var callerVisible int
	if err := db.WithScope(t.Context(), claims, "outbox-rls-tenant", func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1`, objectBucket).Scan(&callerVisible)
	}); err != nil {
		t.Fatal(err)
	}
	if callerVisible != 0 {
		t.Fatalf("hidden object unexpectedly visible to bucket owner: %d", callerVisible)
	}
	if err := service.DeleteBucket(t.Context(), claims, objectBucket); !errors.Is(err, storage.ErrNotEmpty) {
		t.Fatalf("DeleteBucket with RLS-hidden object error = %v, want ErrNotEmpty", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var buckets, hidden int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.buckets where id=$1`, objectBucket).Scan(&buckets); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1 and name=$2 and version=$3`, objectBucket, hiddenName, hiddenVersion).Scan(&hidden); err != nil {
			return err
		}
		if buckets != 1 || hidden != 1 {
			t.Fatalf("bucket/hidden object after rejected delete = %d/%d, want 1/1", buckets, hidden)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var created, deleted int
		if err := tx.QueryRow(t.Context(), `
select count(*) filter (where data->'event'->>'type'='Bucket:Created')::int,
       count(*) filter (where data->'event'->>'type'='Bucket:Deleted')::int
from pgboss_v10.job
where name='webhooks' and data->'tenant'->>'ref'='outbox-rls-tenant'
  and data->'event'->'payload'->>'bucketId' like $1`, prefix+"%").Scan(&created, &deleted); err != nil {
			return err
		}
		if created != 2 || deleted != 1 {
			t.Fatalf("bucket lifecycle jobs = created:%d deleted:%d, want 2/1", created, deleted)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertOutboxObjectState(t *testing.T, db *database.Pool, bucket, name string, wantObjects, wantDeleteJobs int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var objects, jobs int
		if err := tx.QueryRow(t.Context(), `select count(*) from storage.objects where bucket_id=$1 and name=$2`, bucket, name).Scan(&objects); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `
select count(*) from pgboss_v10.job
where name='object:admin:delete' and data->>'bucketId'=$1 and data->>'name'=$2`, bucket, name).Scan(&jobs); err != nil {
			return err
		}
		if objects != wantObjects || jobs != wantDeleteJobs {
			t.Fatalf("object state = metadata:%d delete-jobs:%d, want %d/%d", objects, jobs, wantObjects, wantDeleteJobs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
