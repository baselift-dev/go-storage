package storage_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestS3ListObjectsUsesDatabaseCursorAndDelimiterIntegration(t *testing.T) {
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
	bucket := "s3-list-" + uuid.NewString()
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, err := tx.Exec(context.Background(), `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,public) values($1,$1,false)`, bucket); err != nil {
			return err
		}
		for index := 0; index < 1005; index++ {
			name := fmt.Sprintf("flat/%04d", index)
			if _, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,version,metadata) values($1,$2,$3,'{"size":1,"eTag":"content-etag"}'::jsonb)`, bucket, name, uuid.NewString()); err != nil {
				return err
			}
		}
		for _, name := range []string{"tree/a/1", "tree/a/2", "tree/b/1", "tree/root"} {
			if _, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,version,metadata) values($1,$2,$3,'{"size":1}'::jsonb)`, bucket, name, uuid.NewString()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(db, fileStore, "s3-list-test")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	uploaded, err := service.Upload(t.Context(), claims, bucket, "etag.txt", strings.NewReader("payload"), 7, "text/plain", "", true)
	if err != nil {
		t.Fatal(err)
	}
	body, info, err := fileStore.Get(t.Context(), service.Key(bucket, uploaded.Name, uploaded.Version))
	if err != nil {
		t.Fatal(err)
	}
	_ = body.Close()
	if got, _ := uploaded.Metadata["eTag"].(string); got == "" || strings.Trim(got, `"`) != strings.Trim(info.ETag, `"`) {
		t.Fatalf("persisted ETag = %q, backend ETag = %q", got, info.ETag)
	}
	first, more, err := service.ListS3ObjectsPage(t.Context(), claims, bucket, "flat/", "", "", 1000)
	if err != nil || !more || len(first) != 1000 {
		t.Fatalf("first page: len=%d more=%v err=%v", len(first), more, err)
	}
	if first[999].Key != "flat/0999" {
		t.Fatalf("first page last key = %q", first[999].Key)
	}
	second, more, err := service.ListS3ObjectsPage(t.Context(), claims, bucket, "flat/", "", first[len(first)-1].Key, 1000)
	if err != nil || more || len(second) != 5 || second[0].Key != "flat/1000" || second[4].Key != "flat/1004" {
		t.Fatalf("second page = %#v, more=%v err=%v", second, more, err)
	}

	tree, more, err := service.ListS3ObjectsPage(t.Context(), claims, bucket, "tree/", "/", "", 2)
	if err != nil || !more || len(tree) != 2 || tree[0].Key != "tree/a/" || !tree[0].IsPrefix || tree[1].Key != "tree/b/" || !tree[1].IsPrefix {
		t.Fatalf("delimiter first page = %#v, more=%v err=%v", tree, more, err)
	}
	tree, more, err = service.ListS3ObjectsPage(t.Context(), claims, bucket, "tree/", "/", tree[1].Key, 2)
	if err != nil || more || len(tree) != 1 || tree[0].Key != "tree/root" || tree[0].Object == nil {
		t.Fatalf("delimiter second page = %#v, more=%v err=%v", tree, more, err)
	}
}
