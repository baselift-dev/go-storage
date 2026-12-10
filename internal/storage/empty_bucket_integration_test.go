package storage_test

import (
	"context"
	"errors"
	"fmt"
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

// This test owns rows in GO_STORAGE_TEST_DATABASE_URL. Point it at a
// disposable database, never a shared development database.
func TestEmptyBucketQueuesAndDrainsMoreThanOneListPageIntegration(t *testing.T) {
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

	tenant := "empty-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := tenant + "-bucket"
	tooLargeBucket := tenant + "-too-large"
	cleanup := func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, err := tx.Exec(cleanupCtx, `
delete from pgboss_v10.job where data->'tenant'->>'ref'=$1;
delete from storage.buckets where id=any($2::text[])`, tenant, []string{bucket, tooLargeBucket})
			return err
		})
	}
	t.Cleanup(cleanup)

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1),($2,$2)`, bucket, tooLargeBucket); err != nil {
			return err
		}
		for start := 0; start < 1001; start += 250 {
			end := min(start+250, 1001)
			values := make([]string, 0, end-start)
			for i := start; i < end; i++ {
				values = append(values, fmt.Sprintf("object-%04d", i))
			}
			if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,created_at)
select $1,name,gen_random_uuid()::text,now()-interval '1 minute'
from unnest($2::text[]) name`, bucket, values); err != nil {
				return err
			}
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,created_at)
values($1,'a',gen_random_uuid()::text,now()-interval '1 minute'),
      ($1,'b',gen_random_uuid()::text,now()-interval '1 minute')`, tooLargeBucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	fileStore, err := blob.NewFile(root)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3, StorageBackend: "file", StorageFileRoot: root, TenantID: tenant}
	q := queue.New(db, cfg)
	service := storage.New(db, fileStore, tenant)
	service.SetLifecycleEventSink(q)
	service.SetEmptyBucketMax(2000)
	serviceRole := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	limit := int64(100)
	if err := service.UpdateBucket(t.Context(), serviceRole, bucket, nil, &limit, true, []string{"image/*"}, true); err != nil {
		t.Fatalf("set bucket limits: %v", err)
	}
	configured, err := service.GetBucket(t.Context(), serviceRole, bucket)
	if err != nil || configured.FileSizeLimit == nil || *configured.FileSizeLimit != limit || len(configured.AllowedMimeTypes) != 1 {
		t.Fatalf("configured bucket = %#v, err = %v", configured, err)
	}
	if err := service.UpdateBucket(t.Context(), serviceRole, bucket, nil, nil, true, nil, true); err != nil {
		t.Fatalf("clear bucket limits: %v", err)
	}
	cleared, err := service.GetBucket(t.Context(), serviceRole, bucket)
	if err != nil || cleared.FileSizeLimit != nil || cleared.AllowedMimeTypes != nil {
		t.Fatalf("cleared bucket = %#v, err = %v", cleared, err)
	}

	if err := service.EmptyBucket(t.Context(), serviceRole, bucket); err != nil {
		t.Fatal(err)
	}
	var queued int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select count(*)::int from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2 and data->>'bucketId'=$3`,
			queue.ObjectAdminDeleteAllBeforeQueueName, tenant, bucket).Scan(&queued)
	}); err != nil {
		t.Fatal(err)
	}
	if queued != 1 {
		t.Fatalf("delete-all-before jobs = %d, want 1", queued)
	}

	for attempt := 0; attempt < 10; attempt++ {
		if _, err := q.Drain(t.Context(), 2000); err != nil {
			t.Fatal(err)
		}
		var remaining int
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1`, bucket).Scan(&remaining)
		}); err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
		if attempt == 9 {
			t.Fatalf("empty bucket left %d objects", remaining)
		}
	}

	service.SetEmptyBucketMax(1)
	if err := service.EmptyBucket(t.Context(), serviceRole, tooLargeBucket); !errors.Is(err, storage.ErrUnableToEmptyBucket) {
		t.Fatalf("too-large EmptyBucket error = %v", err)
	}
}
