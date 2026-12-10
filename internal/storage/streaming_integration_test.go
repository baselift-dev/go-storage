package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns rows and schema in GO_STORAGE_TEST_DATABASE_URL. Point it at
// a disposable database, never a shared development database.
func TestStreamingUploadBackendsIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := New(db, fileStore, "streaming-tenant")
	claims := auth.Claims{Role: "service_role", Sub: "streaming-owner", Raw: map[string]any{"role": "service_role", "sub": "streaming-owner"}}
	bucket := "streaming-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}

	t.Run("ordinary upload and range remain bounded", func(t *testing.T) {
		reader := &boundedPatternReader{remaining: 2<<20 + 17, value: 'a'}
		object, err := service.Upload(t.Context(), claims, bucket, "ordinary.bin", reader, reader.remaining, "application/octet-stream", "", false)
		if err != nil {
			t.Fatal(err)
		}
		if reader.maxRequest > 128<<10 {
			t.Fatalf("backend requested %d bytes in one read", reader.maxRequest)
		}
		authorized, err := service.AuthorizeObjectRead(t.Context(), claims, bucket, object.Name)
		if err != nil || authorized.Version != object.Version {
			t.Fatalf("AuthorizeObjectRead() = %+v, %v", authorized, err)
		}
		_, body, rangeSize, totalSize, _, err := service.GetObjectRange(t.Context(), claims, bucket, object.Name, false, 1024, 2047)
		if err != nil {
			t.Fatal(err)
		}
		defer body.Close()
		raw, err := io.ReadAll(body)
		if err != nil || len(raw) != 1024 || raw[0] != 'a' || rangeSize != 1024 || totalSize != 2<<20+17 {
			t.Fatalf("range len=%d rangeSize=%d total=%d err=%v", len(raw), rangeSize, totalSize, err)
		}
		if err := service.CheckUploadPermission(t.Context(), claims, bucket, "permission-probe.bin", claims.Sub, false, "application/octet-stream", 3, map[string]any{"probe": true}); err != nil {
			t.Fatal(err)
		}
		assertObjectCount(t, db, bucket, "permission-probe.bin", 0)
	})

	t.Run("multipart stores only metadata in postgres", func(t *testing.T) {
		upload, err := service.CreateMultipart(t.Context(), claims, bucket, "multipart.bin", "application/octet-stream", "", map[string]string{"source": "integration"})
		if err != nil {
			t.Fatal(err)
		}
		firstReader := &boundedPatternReader{remaining: 5 << 20, value: 'm'}
		first, err := service.PutMultipartPart(t.Context(), claims, upload.ID, 1, firstReader)
		if err != nil {
			t.Fatal(err)
		}
		second, err := service.PutMultipartPart(t.Context(), claims, upload.ID, 2, strings.NewReader("tail"))
		if err != nil {
			t.Fatal(err)
		}
		if first.Size != 5<<20 || second.Size != 4 || firstReader.maxRequest > 128<<10 {
			t.Fatalf("parts = %+v %+v maxRead=%d", first, second, firstReader.maxRequest)
		}
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			var count int
			var total int64
			var legacyExists bool
			return tx.QueryRow(t.Context(), `
				select count(*),coalesce(sum(size),0),to_regclass('storage.s3_multipart_upload_parts') is not null
				from storage.s3_multipart_uploads_parts where upload_id=$1`, upload.ID).Scan(&count, &total, &legacyExists)
		}); err != nil {
			t.Fatal(err)
		}
		object, err := service.CompleteMultipart(t.Context(), claims, upload.ID)
		if err != nil {
			t.Fatal(err)
		}
		_, body, _, _, _, err := service.GetObjectRange(t.Context(), claims, bucket, object.Name, false, 5<<20, 5<<20+3)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(body)
		_ = body.Close()
		if string(raw) != "tail" {
			t.Fatalf("multipart tail = %q", raw)
		}
	})

	t.Run("tus staging is shared and terminal retry converges", func(t *testing.T) {
		upload, err := service.CreateResumableStream(t.Context(), claims, bucket, "resumable.bin", 1024, "application/octet-stream", "", false, &boundedPatternReader{remaining: 400, value: 'r'})
		if err != nil {
			t.Fatal(err)
		}
		otherReplica := New(db, fileStore, "streaming-tenant")
		completed, err := otherReplica.AppendResumable(t.Context(), claims, upload.ID, 400, &boundedPatternReader{remaining: 624, value: 'r'})
		if err != nil {
			t.Fatal(err)
		}
		if !completed.Completed || completed.Offset != completed.Length {
			t.Fatalf("completed upload = %+v", completed)
		}
		if _, err := service.AppendResumable(t.Context(), claims, upload.ID, 1024, strings.NewReader("")); err != nil {
			t.Fatalf("idempotent terminal retry: %v", err)
		}
		assertTusState(t, db, upload.ID, 0, 0, true)

		failing := &failFinalOnceStore{Store: fileStore}
		failedService := New(db, failing, "streaming-tenant")
		crashUpload, err := failedService.CreateResumableStream(t.Context(), claims, bucket, "terminal-retry.bin", 32, "application/octet-stream", "", false, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := failedService.AppendResumable(t.Context(), claims, crashUpload.ID, 0, strings.NewReader(strings.Repeat("x", 32))); err == nil {
			t.Fatal("injected finalization failure succeeded")
		}
		stuck, err := service.GetResumable(t.Context(), claims, crashUpload.ID)
		if err != nil || stuck.Offset != stuck.Length || stuck.Completed {
			t.Fatalf("durable terminal state = %+v, %v", stuck, err)
		}
		recovered, err := service.AppendResumable(t.Context(), claims, crashUpload.ID, stuck.Offset, strings.NewReader(""))
		if err != nil {
			t.Fatalf("terminal recovery: %v", err)
		}
		if !recovered.Completed {
			t.Fatalf("recovered upload = %+v", recovered)
		}
		assertTusState(t, db, crashUpload.ID, 0, 0, true)
	})

	t.Run("expired tus upload is fenced and staging is reclaimed", func(t *testing.T) {
		expiring := New(db, fileStore, "streaming-tenant")
		expiring.SetTUSExpiry(time.Hour)
		upload, err := expiring.CreateResumableStream(t.Context(), claims, bucket, "expired.bin", 10, "application/octet-stream", "", false, strings.NewReader("abc"))
		if err != nil {
			t.Fatal(err)
		}
		var stagingKey string
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			if err := tx.QueryRow(t.Context(), `select object_key from storage.tus_upload_chunks where upload_id=$1`, upload.ID).Scan(&stagingKey); err != nil {
				return err
			}
			_, err := tx.Exec(t.Context(), `update storage.tus_uploads set expires_at=clock_timestamp()-interval '1 second' where id=$1`, upload.ID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := expiring.GetResumable(t.Context(), claims, upload.ID); !errors.Is(err, ErrUploadExpired) {
			t.Fatalf("GetResumable expired error = %v", err)
		}
		if removed, err := expiring.CleanupExpiredResumables(t.Context(), 10); err != nil || removed != 1 {
			t.Fatalf("CleanupExpiredResumables = %d, %v", removed, err)
		}
		if _, _, err := fileStore.Get(t.Context(), stagingKey); err == nil {
			t.Fatal("expired staging blob still exists")
		}
		var rows int
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select count(*)::int from storage.tus_uploads where id=$1`, upload.ID).Scan(&rows)
		}); err != nil || rows != 0 {
			t.Fatalf("expired upload rows = %d, %v", rows, err)
		}
	})
}

type boundedPatternReader struct {
	remaining  int64
	value      byte
	maxRequest int
}

func (r *boundedPatternReader) Read(p []byte) (int, error) {
	if len(p) > r.maxRequest {
		r.maxRequest = len(p)
	}
	if r.remaining == 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	for i := range p {
		p[i] = r.value
	}
	r.remaining -= int64(len(p))
	return len(p), nil
}

type failFinalOnceStore struct {
	Store  *blob.FileStore
	failed atomic.Bool
}

func (s *failFinalOnceStore) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string, metadata map[string]string) (string, error) {
	if !strings.Contains(key, "/__tus/") && s.failed.CompareAndSwap(false, true) {
		return "", errors.New("injected final object failure")
	}
	return s.Store.Put(ctx, key, body, size, contentType, metadata)
}

func (s *failFinalOnceStore) Get(ctx context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	return s.Store.Get(ctx, key)
}

func (s *failFinalOnceStore) Delete(ctx context.Context, key string) error {
	return s.Store.Delete(ctx, key)
}

func assertObjectCount(t *testing.T, db *database.Pool, bucket, name string, want int) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var got int
		if err := tx.QueryRow(t.Context(), "select count(*) from storage.objects where bucket_id=$1 and name=$2", bucket, name).Scan(&got); err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("object count=%d want=%d", got, want)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertTusState(t *testing.T, db *database.Pool, id string, wantContent, wantChunks int, completed bool) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var contentLength, chunks int
		var isCompleted bool
		if err := tx.QueryRow(t.Context(), `
			select octet_length(content),(select count(*) from storage.tus_upload_chunks where upload_id=$1),completed_at is not null
			from storage.tus_uploads where id=$1`, id).Scan(&contentLength, &chunks, &isCompleted); err != nil {
			return err
		}
		if contentLength != wantContent || chunks != wantChunks || isCompleted != completed {
			return fmt.Errorf("TUS state content=%d chunks=%d completed=%v", contentLength, chunks, isCompleted)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
