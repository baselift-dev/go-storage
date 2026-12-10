package queue

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns rows in GO_STORAGE_TEST_DATABASE_URL. Point it at a
// disposable database, never a shared development database.
func TestRetentionPersistsDeleteOutboxBeforeBlobIOIntegration(t *testing.T) {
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

	tenant := "retention-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := tenant + "-bucket"
	name := "expired.bin"
	version := uuid.NewString()
	root := t.TempDir()
	cfg := config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3, StorageBackend: "file", StorageFileRoot: root}
	fileStore, err := blob.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	key := queueObjectKey(cfg, tenant, bucket, name, version)
	if _, err := fileStore.Put(t.Context(), key, strings.NewReader("expired"), 7, "application/octet-stream", nil); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,created_at)
values($1,$2,$3,now()-interval '2 hours')`, bucket, name, version)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, err := tx.Exec(cleanupCtx, `
delete from pgboss_v10.job where data->'tenant'->>'ref'=$1;
delete from storage.buckets where id=$2`, tenant, bucket)
			return err
		})
	})

	payload := objectAdminDeleteAllBeforeJob{Before: time.Now().Add(-time.Hour).UTC().Format(time.RFC3339), BucketID: bucket}
	payload.Tenant.Ref = tenant
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	q := New(db, cfg)
	if err := q.runObjectAdminDeleteAllBefore(t.Context(), Job{Name: ObjectAdminDeleteAllBeforeQueueName, Data: raw}); err != nil {
		t.Fatal(err)
	}

	var deleteRaw []byte
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var objects int
		if err := tx.QueryRow(t.Context(), `select count(*) from storage.objects where bucket_id=$1 and name=$2`, bucket, name).Scan(&objects); err != nil {
			return err
		}
		if objects != 0 {
			t.Fatalf("retention metadata rows = %d, want 0", objects)
		}
		return tx.QueryRow(t.Context(), `
select data from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2 and data->>'bucketId'=$3 and data->>'name'=$4`,
			ObjectAdminDeleteQueueName, tenant, bucket, name).Scan(&deleteRaw)
	}); err != nil {
		t.Fatal(err)
	}

	// Retention committed metadata and the cleanup request, but did no provider
	// I/O in that transaction. The dedicated job performs the physical delete.
	if body, _, err := fileStore.Get(t.Context(), key); err != nil {
		t.Fatalf("retention deleted blob before outbox worker: %v", err)
	} else {
		_ = body.Close()
	}
	if err := q.runObjectAdminDelete(t.Context(), Job{Name: ObjectAdminDeleteQueueName, Data: deleteRaw}); err != nil {
		t.Fatal(err)
	}
	if body, _, err := fileStore.Get(t.Context(), key); err == nil {
		_ = body.Close()
		t.Fatal("object delete worker left physical blob behind")
	}
}
