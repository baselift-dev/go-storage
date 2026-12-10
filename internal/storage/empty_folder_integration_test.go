package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns a uniquely named bucket in GO_STORAGE_TEST_DATABASE_URL.
// Point it at a disposable database, never a shared development database.
func TestEmptyFolderPlaceholderUploadSemanticsIntegration(t *testing.T) {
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

	bucket := "empty-folder-" + uuid.NewString()
	t.Cleanup(func() {
		if cleanupErr := db.Super(context.Background(), func(tx pgx.Tx) error {
			ctx := context.Background()
			for _, statement := range []string{
				`delete from storage.tus_upload_chunks where upload_id in (select id from storage.tus_uploads where bucket_id=$1)`,
				`delete from storage.tus_uploads where bucket_id=$1`,
				`delete from storage.s3_multipart_uploads where bucket_id=$1`,
				`delete from storage.objects where bucket_id=$1`,
				`delete from storage.buckets where id=$1`,
			} {
				if _, cleanupErr := tx.Exec(ctx, statement, bucket); cleanupErr != nil {
					return cleanupErr
				}
			}
			return nil
		}); cleanupErr != nil {
			t.Errorf("clean empty-folder integration rows: %v", cleanupErr)
		}
	})
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := New(db, fileStore, "empty-folder-tenant")
	claims := auth.Claims{Role: "service_role", Sub: "empty-folder-owner", Raw: map[string]any{"role": "service_role", "sub": "empty-folder-owner"}}
	if err := service.CreateBucket(t.Context(), claims, Bucket{
		ID: bucket, Name: bucket, AllowedMimeTypes: []string{"image/png"},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := service.Upload(t.Context(), claims, bucket, "ordinary.txt", strings.NewReader(""), 0, "text/plain", "", false); !errors.Is(err, ErrMime) {
		t.Fatalf("ordinary disallowed MIME upload error = %v, want ErrMime", err)
	}

	name := "folder/.emptyFolderPlaceholder"
	object, err := service.Upload(t.Context(), claims, bucket, name, strings.NewReader(""), 0, "text/plain", "", false)
	if err != nil {
		t.Fatalf("zero-byte placeholder with disallowed MIME: %v", err)
	}
	if object.Name != name {
		t.Fatalf("placeholder object = %+v", object)
	}
	_, body, size, _, err := service.GetObject(t.Context(), claims, bucket, name, false)
	if err != nil {
		t.Fatal(err)
	}
	raw, readErr := io.ReadAll(body)
	_ = body.Close()
	if readErr != nil || size != 0 || len(raw) != 0 {
		t.Fatalf("placeholder body size=%d len=%d err=%v", size, len(raw), readErr)
	}

	knownName := "known/.emptyFolderPlaceholder"
	if _, err := service.Upload(t.Context(), claims, bucket, knownName, strings.NewReader("x"), 1, "image/png", "", false); !errors.Is(err, ErrSize) {
		t.Fatalf("known nonzero placeholder error = %v, want ErrSize", err)
	}
	assertObjectCount(t, db, bucket, knownName, 0)
	declaredEmptyName := "declared-empty/.emptyFolderPlaceholder"
	if _, err := service.Upload(t.Context(), claims, bucket, declaredEmptyName, strings.NewReader("x"), 0, "image/png", "", false); !errors.Is(err, ErrSize) {
		t.Fatalf("declared-empty placeholder with a body error = %v, want ErrSize", err)
	}
	assertObjectCount(t, db, bucket, declaredEmptyName, 0)

	streamedName := "streamed/.emptyFolderPlaceholder"
	if _, err := service.Upload(t.Context(), claims, bucket, streamedName, strings.NewReader("x"), -1, "image/png", "", false); !errors.Is(err, ErrSize) {
		t.Fatalf("unknown-length nonzero placeholder error = %v, want ErrSize", err)
	}
	assertObjectCount(t, db, bucket, streamedName, 0)

	if err := service.CheckUploadPermission(t.Context(), claims, bucket, "probe/.emptyFolderPlaceholder", claims.Sub, false, "text/plain", 0, nil); err != nil {
		t.Fatalf("zero-byte placeholder permission probe with disallowed MIME: %v", err)
	}
	if err := service.CheckUploadPermission(t.Context(), claims, bucket, "probe/.emptyFolderPlaceholder", claims.Sub, false, "image/png", 1, nil); !errors.Is(err, ErrSize) {
		t.Fatalf("nonzero placeholder permission probe error = %v, want ErrSize", err)
	}

	multipartName := "multipart/.emptyFolderPlaceholder"
	multipart, err := service.CreateMultipart(t.Context(), claims, bucket, multipartName, "text/plain", "", nil)
	if err != nil {
		t.Fatalf("create placeholder multipart with disallowed MIME: %v", err)
	}
	if _, err := service.PutMultipartPartSizedForObject(t.Context(), claims, multipart.ID, bucket, multipartName, 1, strings.NewReader("x"), 1); !errors.Is(err, ErrSize) {
		t.Fatalf("nonzero placeholder multipart part error = %v, want ErrSize", err)
	}
	if err := service.AbortMultipart(t.Context(), claims, multipart.ID); err != nil {
		t.Fatalf("abort placeholder multipart: %v", err)
	}

	if _, err := service.CreateResumableStream(t.Context(), claims, bucket, "tus-nonzero/.emptyFolderPlaceholder", 1, "image/png", "", false, nil); !errors.Is(err, ErrSize) {
		t.Fatalf("nonzero placeholder resumable error = %v, want ErrSize", err)
	}
	if _, err := service.CreateResumableStream(t.Context(), claims, bucket, "tus-zero/.emptyFolderPlaceholder", 0, "text/plain", "", false, nil); err != nil {
		t.Fatalf("zero-byte placeholder resumable with disallowed MIME: %v", err)
	}
}
