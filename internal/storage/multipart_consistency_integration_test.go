package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns rows in GO_STORAGE_TEST_DATABASE_URL. Point it at a
// disposable database; it deliberately coordinates multiple service replicas.
func TestMultipartOperationLeasesIntegration(t *testing.T) {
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
	claims := auth.Claims{Role: "service_role", Sub: "multipart-lease-owner", Raw: map[string]any{"role": "service_role", "sub": "multipart-lease-owner"}}
	bucket := "multipart-lease-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	base := New(db, fileStore, "multipart-lease-tenant")
	if err := base.CreateBucket(t.Context(), claims, Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}

	t.Run("same part is fenced while different parts remain parallel", func(t *testing.T) {
		gate := newMultipartGateStore(fileStore)
		gate.blockWritePart = 1
		serviceA := New(db, gate, "multipart-lease-tenant")
		serviceB := New(db, gate, "multipart-lease-tenant")
		upload, err := serviceA.CreateMultipart(t.Context(), claims, bucket, "parallel.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		firstDone := make(chan error, 1)
		go func() {
			_, putErr := serviceA.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("first"))
			firstDone <- putErr
		}()
		gate.waitWrite(t, 1)

		if _, err := serviceB.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("competing")); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("same-part competing write error = %v, want ErrMultipartBusy", err)
		}
		if _, err := serviceB.PutMultipartPart(t.Context(), claims, upload.ID, 2, strings.NewReader("second")); err != nil {
			t.Fatalf("different part was unnecessarily serialized: %v", err)
		}
		if err := serviceB.AbortMultipart(t.Context(), claims, upload.ID); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("terminal operation during part write = %v, want ErrMultipartBusy", err)
		}
		gate.releaseWrite()
		if err := <-firstDone; err != nil {
			t.Fatal(err)
		}
		parts, err := base.ListMultipartParts(t.Context(), claims, upload.ID)
		if err != nil || len(parts) != 2 || parts[0].Number != 1 || parts[1].Number != 2 {
			t.Fatalf("parts after parallel writes = %+v, %v", parts, err)
		}
		if err := base.AbortMultipart(t.Context(), claims, upload.ID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("completion excludes abort and new parts", func(t *testing.T) {
		gate := newMultipartGateStore(fileStore)
		serviceA := New(db, gate, "multipart-lease-tenant")
		serviceB := New(db, gate, "multipart-lease-tenant")
		upload, err := serviceA.CreateMultipart(t.Context(), claims, bucket, "complete.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := serviceA.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("complete")); err != nil {
			t.Fatal(err)
		}
		gate.blockFinish = true
		completeDone := make(chan error, 1)
		go func() {
			_, completeErr := serviceA.CompleteMultipart(t.Context(), claims, upload.ID)
			completeDone <- completeErr
		}()
		gate.waitFinish(t)
		if err := serviceB.AbortMultipart(t.Context(), claims, upload.ID); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("abort during completion = %v, want ErrMultipartBusy", err)
		}
		if _, err := serviceB.PutMultipartPart(t.Context(), claims, upload.ID, 2, strings.NewReader("late")); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("part during completion = %v, want ErrMultipartBusy", err)
		}
		gate.releaseFinish()
		if err := <-completeDone; err != nil {
			t.Fatal(err)
		}
		if _, found, err := base.findMultipartUploadSuper(t.Context(), upload.ID); err != nil || found {
			t.Fatalf("completed upload row found=%v err=%v", found, err)
		}
	})

	t.Run("abort excludes completion and new parts", func(t *testing.T) {
		gate := newMultipartGateStore(fileStore)
		serviceA := New(db, gate, "multipart-lease-tenant")
		serviceB := New(db, gate, "multipart-lease-tenant")
		upload, err := serviceA.CreateMultipart(t.Context(), claims, bucket, "abort.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := serviceA.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("abort")); err != nil {
			t.Fatal(err)
		}
		gate.blockCancel = true
		abortDone := make(chan error, 1)
		go func() { abortDone <- serviceA.AbortMultipart(t.Context(), claims, upload.ID) }()
		gate.waitCancel(t)
		if _, err := serviceB.CompleteMultipart(t.Context(), claims, upload.ID); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("completion during abort = %v, want ErrMultipartBusy", err)
		}
		if _, err := serviceB.PutMultipartPart(t.Context(), claims, upload.ID, 2, strings.NewReader("late")); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("part during abort = %v, want ErrMultipartBusy", err)
		}
		gate.releaseCancel()
		if err := <-abortDone; err != nil {
			t.Fatal(err)
		}
		if _, found, err := base.findMultipartUploadSuper(t.Context(), upload.ID); err != nil || found {
			t.Fatalf("aborted upload row found=%v err=%v", found, err)
		}
	})

	t.Run("lost provider acknowledgements converge on retry", func(t *testing.T) {
		completeGate := newMultipartGateStore(fileStore)
		completeGate.failFinishAck = true
		completeService := New(db, completeGate, "multipart-lease-tenant")
		upload, err := completeService.CreateMultipart(t.Context(), claims, bucket, "finish-ack.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := completeService.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("finished")); err != nil {
			t.Fatal(err)
		}
		if object, err := completeService.CompleteMultipart(t.Context(), claims, upload.ID); err != nil || object.Version != upload.Version {
			t.Fatalf("completion after lost provider acknowledgement = %+v, %v", object, err)
		}

		abortGate := newMultipartGateStore(fileStore)
		abortGate.failCancelAck = true
		abortService := New(db, abortGate, "multipart-lease-tenant")
		aborted, err := abortService.CreateMultipart(t.Context(), claims, bucket, "abort-ack.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := abortService.AbortMultipart(t.Context(), claims, aborted.ID); err == nil {
			t.Fatal("injected lost abort acknowledgement unexpectedly succeeded")
		}
		if err := abortService.AbortMultipart(t.Context(), claims, aborted.ID); err != nil {
			t.Fatalf("abort retry after lost provider acknowledgement: %v", err)
		}
	})

	t.Run("expired crash lease is recovered", func(t *testing.T) {
		upload, err := base.CreateMultipart(t.Context(), claims, bucket, "recover.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
				insert into storage.s3_multipart_upload_leases(upload_id,part_number,token,kind,expires_at)
				values($1,1,$2,'part',now()-interval '1 second')`, upload.ID, uuid.New())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := base.PutMultipartPart(t.Context(), claims, upload.ID, 1, strings.NewReader("recovered")); err != nil {
			t.Fatalf("put after expired lease: %v", err)
		}
		if err := base.AbortMultipart(t.Context(), claims, upload.ID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("expired holder cannot renew or finalize", func(t *testing.T) {
		upload, err := base.CreateMultipart(t.Context(), claims, bucket, "expired-holder.bin", "application/octet-stream", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		lease, err := base.acquireMultipartLease(t.Context(), claims, upload, 0, "complete")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
				update storage.s3_multipart_upload_leases
				set expires_at=now()-interval '1 second'
				where upload_id=$1 and part_number=0 and token=$2`, upload.ID, lease.token)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if base.renewMultipartLease(t.Context(), lease) {
			t.Fatal("expired holder unexpectedly renewed its lease")
		}
		if base.multipartLeaseOwned(t.Context(), lease) {
			t.Fatal("expired holder unexpectedly remained fenced in")
		}
		if _, _, _, err := base.snapshotMultipartCompletion(t.Context(), claims, upload, lease, nil); !errors.Is(err, ErrMultipartBusy) {
			t.Fatalf("snapshot with expired lease error = %v, want ErrMultipartBusy", err)
		}
		base.releaseMultipartLease(t.Context(), lease)
		if err := base.AbortMultipart(t.Context(), claims, upload.ID); err != nil {
			t.Fatal(err)
		}
	})
}

type multipartGateStore struct {
	blob.Store
	multipart blob.MultipartStore

	mu             sync.Mutex
	blockWritePart int
	writeBlocked   bool
	writeEntered   chan int
	writeRelease   chan struct{}
	blockFinish    bool
	failFinishAck  bool
	finishEntered  chan struct{}
	finishRelease  chan struct{}
	blockCancel    bool
	failCancelAck  bool
	cancelEntered  chan struct{}
	cancelRelease  chan struct{}
}

func newMultipartGateStore(store interface {
	blob.Store
	blob.MultipartStore
}) *multipartGateStore {
	return &multipartGateStore{
		Store:         store,
		multipart:     store,
		writeEntered:  make(chan int, 8),
		writeRelease:  make(chan struct{}),
		finishEntered: make(chan struct{}, 1),
		finishRelease: make(chan struct{}),
		cancelEntered: make(chan struct{}, 1),
		cancelRelease: make(chan struct{}),
	}
}

func (s *multipartGateStore) BeginMultipart(ctx context.Context, key, contentType, cacheControl string, metadata map[string]string) (string, error) {
	return s.multipart.BeginMultipart(ctx, key, contentType, cacheControl, metadata)
}

func (s *multipartGateStore) WriteMultipartPart(ctx context.Context, key, uploadID string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	s.mu.Lock()
	shouldBlock := number == s.blockWritePart && !s.writeBlocked
	if shouldBlock {
		s.writeBlocked = true
	}
	s.mu.Unlock()
	s.writeEntered <- number
	if shouldBlock {
		select {
		case <-ctx.Done():
			return minio.ObjectPart{}, ctx.Err()
		case <-s.writeRelease:
		}
	}
	return s.multipart.WriteMultipartPart(ctx, key, uploadID, number, body, size)
}

func (s *multipartGateStore) FinishMultipart(ctx context.Context, key, uploadID string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	if s.blockFinish {
		s.finishEntered <- struct{}{}
		select {
		case <-ctx.Done():
			return minio.UploadInfo{}, ctx.Err()
		case <-s.finishRelease:
		}
	}
	result, err := s.multipart.FinishMultipart(ctx, key, uploadID, parts)
	s.mu.Lock()
	failAck := s.failFinishAck
	s.failFinishAck = false
	s.mu.Unlock()
	if err == nil && failAck {
		return minio.UploadInfo{}, fmt.Errorf("injected lost finish acknowledgement")
	}
	return result, err
}

func (s *multipartGateStore) CancelMultipart(ctx context.Context, key, uploadID string) error {
	if s.blockCancel {
		s.cancelEntered <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.cancelRelease:
		}
	}
	err := s.multipart.CancelMultipart(ctx, key, uploadID)
	s.mu.Lock()
	failAck := s.failCancelAck
	s.failCancelAck = false
	s.mu.Unlock()
	if err == nil && failAck {
		return fmt.Errorf("injected lost cancel acknowledgement")
	}
	return err
}

func (s *multipartGateStore) waitWrite(t *testing.T, number int) {
	t.Helper()
	select {
	case got := <-s.writeEntered:
		if got != number {
			t.Fatalf("provider write part=%d want=%d", got, number)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for provider write")
	}
}

func (s *multipartGateStore) releaseWrite() { close(s.writeRelease) }

func (s *multipartGateStore) waitFinish(t *testing.T) {
	t.Helper()
	select {
	case <-s.finishEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for provider completion")
	}
}

func (s *multipartGateStore) releaseFinish() { close(s.finishRelease) }

func (s *multipartGateStore) waitCancel(t *testing.T) {
	t.Helper()
	select {
	case <-s.cancelEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for provider cancellation")
	}
}

func (s *multipartGateStore) releaseCancel() { close(s.cancelRelease) }
