package storage

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestMultipartCompletionLifecycleUsesPostThenPutIntegration(t *testing.T) {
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
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	runID := strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := "multipartlifecycle" + runID
	name := "same-key.bin"
	claims := auth.Claims{Role: "service_role", Sub: "multipart-lifecycle-owner", Raw: map[string]any{"role": "service_role", "sub": "multipart-lifecycle-owner"}}
	service := New(db, fileStore, "multipart-lifecycle-tenant")
	recorder := &multipartLifecycleRecorder{}
	service.SetLifecycleEventSink(recorder)
	if err := service.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `delete from storage.s3_multipart_uploads where bucket_id=$1`, bucket); err != nil {
				return err
			}
			if _, err := tx.Exec(context.Background(), `delete from storage.objects where bucket_id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	complete := func(payload string) {
		upload, err := service.CreateMultipart(t.Context(), claims, bucket, name, "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader(payload)); err != nil {
			t.Fatal(err)
		}
		if _, err := service.CompleteMultipart(t.Context(), claims, upload.ID); err != nil {
			t.Fatal(err)
		}
	}

	complete("first")
	complete("second")
	if got := recorder.typesFor(bucket, name); strings.Join(got, ",") != "ObjectCreated:Post,ObjectCreated:Put" {
		t.Fatalf("multipart lifecycle events = %v", got)
	}
}

type multipartLifecycleRecorder struct {
	mu     sync.Mutex
	events []LifecycleEvent
}

func (r *multipartLifecycleRecorder) EnqueueLifecycle(_ context.Context, event LifecycleEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
	return nil
}

func (r *multipartLifecycleRecorder) typesFor(bucket, name string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	result := []string{}
	for _, event := range r.events {
		if event.BucketID == bucket && event.Name == name {
			result = append(result, event.Type)
		}
	}
	return result
}
