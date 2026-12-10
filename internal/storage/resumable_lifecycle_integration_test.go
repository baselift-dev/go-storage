package storage

import (
	"context"
	"errors"
	"fmt"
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

// This test owns uniquely named rows in GO_STORAGE_TEST_DATABASE_URL. Point it
// at a disposable database, never a shared development database.
func TestResumableLifecycleIntegration(t *testing.T) {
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

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	testID := strings.ReplaceAll(uuid.NewString(), "-", "")
	tenant := "tus-lifecycle-" + testID
	service := New(db, fileStore, tenant)
	claims := auth.Claims{Role: "service_role", Sub: "tus-lifecycle-owner", Raw: map[string]any{"role": "service_role", "sub": "tus-lifecycle-owner"}}
	buckets := []string{
		"tus-expiry-" + testID,
		"tus-completed-bucket-" + testID,
		"tus-active-bucket-" + testID,
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `delete from storage.tus_uploads where bucket_id=any($1::text[])`, buckets); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=any($1::text[])`, buckets); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `delete from storage.buckets where id=any($1::text[])`, buckets)
			return err
		})
	})

	t.Run("completed rows remain retryable until bounded expiry cleanup", func(t *testing.T) {
		bucket := buckets[0]
		if err := service.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
			t.Fatal(err)
		}
		payloads := []string{"first completed payload", "second completed payload"}
		uploads := make([]ResumableUpload, 0, len(payloads))
		for index, payload := range payloads {
			upload, err := service.CreateResumableStream(t.Context(), claims, bucket, "completed-"+string(rune('a'+index))+".bin", int64(len(payload)), "application/octet-stream", "", false, strings.NewReader(payload))
			if err != nil {
				t.Fatal(err)
			}
			if !upload.Completed || upload.Offset != upload.Length {
				t.Fatalf("completed upload = %+v", upload)
			}
			if _, err := service.AppendResumable(t.Context(), claims, upload.ID, upload.Length, strings.NewReader("")); err != nil {
				t.Fatalf("terminal retry before expiry: %v", err)
			}
			uploads = append(uploads, upload)
		}

		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
				update storage.tus_uploads
				set expires_at='-infinity'::timestamptz
				where id=$1 or id=$2`, uploads[0].ID, uploads[1].ID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if removed, err := service.CleanupExpiredResumables(t.Context(), 1); err != nil || removed != 1 {
			t.Fatalf("first bounded cleanup = %d, %v", removed, err)
		}
		assertResumableRows(t, db, uploads, 1)
		if removed, err := service.CleanupExpiredResumables(t.Context(), 1); err != nil || removed != 1 {
			t.Fatalf("second bounded cleanup = %d, %v", removed, err)
		}
		assertResumableRows(t, db, uploads, 0)

		for index, payload := range payloads {
			_, body, size, _, err := service.GetObject(t.Context(), claims, bucket, uploads[index].Name, false)
			if err != nil {
				t.Fatalf("get final object %q: %v", uploads[index].Name, err)
			}
			raw, readErr := io.ReadAll(body)
			closeErr := body.Close()
			if readErr != nil || closeErr != nil || size != int64(len(payload)) || string(raw) != payload {
				t.Fatalf("final object %q: size=%d body=%q read=%v close=%v", uploads[index].Name, size, raw, readErr, closeErr)
			}
		}
	})

	t.Run("completed bookkeeping does not block bucket deletion", func(t *testing.T) {
		bucket := buckets[1]
		if err := service.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
			t.Fatal(err)
		}
		payload := "completed bucket payload"
		upload, err := service.CreateResumableStream(t.Context(), claims, bucket, "completed.bin", int64(len(payload)), "application/octet-stream", "", false, strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		if !upload.Completed {
			t.Fatalf("completed upload = %+v", upload)
		}
		if err := service.DeleteBucket(t.Context(), claims, bucket); !errors.Is(err, ErrNotEmpty) {
			t.Fatalf("DeleteBucket with final object error = %v", err)
		}
		assertResumableRows(t, db, []ResumableUpload{upload}, 1)
		if err := service.DeleteObject(t.Context(), claims, bucket, upload.Name); err != nil {
			t.Fatal(err)
		}
		if err := service.DeleteBucket(t.Context(), claims, bucket); err != nil {
			t.Fatalf("DeleteBucket with completed bookkeeping: %v", err)
		}
		assertResumableRows(t, db, []ResumableUpload{upload}, 0)
		assertBucketRows(t, db, bucket, 0)
	})

	t.Run("active unfinished upload still blocks bucket deletion", func(t *testing.T) {
		bucket := buckets[2]
		if err := service.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
			t.Fatal(err)
		}
		upload, err := service.CreateResumableStream(t.Context(), claims, bucket, "active.bin", 10, "application/octet-stream", "", false, strings.NewReader("abc"))
		if err != nil {
			t.Fatal(err)
		}
		if err := service.DeleteBucket(t.Context(), claims, bucket); !errors.Is(err, ErrNotEmpty) {
			t.Fatalf("DeleteBucket with active upload error = %v", err)
		}
		assertResumableRows(t, db, []ResumableUpload{upload}, 1)
		assertBucketRows(t, db, bucket, 1)
		if err := service.DeleteResumable(t.Context(), claims, upload.ID); err != nil {
			t.Fatal(err)
		}
		if err := service.DeleteBucket(t.Context(), claims, bucket); err != nil {
			t.Fatalf("DeleteBucket after terminating upload: %v", err)
		}
		assertBucketRows(t, db, bucket, 0)
	})
}

func assertResumableRows(t *testing.T, db *database.Pool, uploads []ResumableUpload, want int) {
	t.Helper()
	ids := make([]string, 0, len(uploads))
	for _, upload := range uploads {
		ids = append(ids, upload.ID)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.tus_uploads where id::text=any($1::text[])`, ids).Scan(&got); err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("resumable row count=%d want=%d", got, want)
		}
		return nil
	}); err != nil {
		t.Fatalf("resumable rows: %v", err)
	}
}

func assertBucketRows(t *testing.T, db *database.Pool, bucket string, want int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), `select count(*)::int from storage.buckets where id=$1`, bucket).Scan(&got); err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("bucket row count=%d want=%d", got, want)
		}
		return nil
	}); err != nil {
		t.Fatalf("bucket rows: %v", err)
	}
}
