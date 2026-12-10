package blob

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

func TestFileStoreRoundTripAndDelete(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	etag, err := store.Put(context.Background(), "default/test/a.txt/version", strings.NewReader("hello"), 5, "text/plain", map[string]string{"version": "version"})
	if err != nil || etag != "5d41402abc4b2a76b9719d911017c592" {
		t.Fatalf("Put() = %q, %v", etag, err)
	}
	body, info, err := store.Get(context.Background(), "default/test/a.txt/version")
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	data, _ := io.ReadAll(body)
	if string(data) != "hello" || info.Size != 5 || info.ContentType != "text/plain" || info.ETag != etag {
		t.Fatalf("unexpected object info: data=%q info=%+v", data, info)
	}
	if err := store.Delete(context.Background(), "default/test/a.txt/version"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(context.Background(), "default/test/a.txt/version"); err == nil {
		t.Fatal("Get() after Delete() succeeded")
	}
}

func TestFileStoreRejectsPathTraversal(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(context.Background(), "../escape", strings.NewReader("x"), 1, "text/plain", nil); err == nil {
		t.Fatal("Put() accepted traversal key")
	}
	if _, err := store.Put(context.Background(), "tenant-a/bucket/../../tenant-b/object", strings.NewReader("x"), 1, "text/plain", nil); err == nil {
		t.Fatal("Put() accepted traversal across tenant prefixes")
	}
}

func TestFileStoreRangeReadsOnlyRequestedBytes(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Put(t.Context(), "tenant/bucket/key/version", strings.NewReader("0123456789"), 10, "text/plain", nil); err != nil {
		t.Fatal(err)
	}
	body, info, err := store.GetRange(t.Context(), "tenant/bucket/key/version", 3, 6)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "3456" || info.Size != 10 {
		t.Fatalf("range = %q size=%d", raw, info.Size)
	}
	if _, _, err := store.GetRange(t.Context(), "tenant/bucket/key/version", 3, 10); err == nil {
		t.Fatal("out-of-bounds range succeeded")
	}
}

func TestFileStoreListPageUsesStableCursorAndBoundedPages(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"tenant/bucket/a/v1", "tenant/bucket/b/v2", "tenant/bucket/c/v3"} {
		if _, err := store.Put(t.Context(), key, strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}
	first, cursor, err := store.ListPage(t.Context(), "tenant/bucket/", "", 3)
	if err != nil {
		t.Fatal(err)
	}
	// Each object has a .meta file, so a limit of three proves the filesystem
	// walk stops at the page boundary rather than accumulating the whole tree.
	if len(first) != 3 || cursor != first[2].Key {
		t.Fatalf("first page = %#v cursor=%q", first, cursor)
	}
	second, next, err := store.ListPage(t.Context(), "tenant/bucket/", cursor, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 3 || next != second[2].Key || second[0].Key <= cursor {
		t.Fatalf("second page = %#v cursor=%q", second, next)
	}
	last, next, err := store.ListPage(t.Context(), "tenant/bucket/", next, 3)
	if err != nil || len(last) != 0 || next != "" {
		t.Fatalf("last page = %#v cursor=%q err=%v", last, next, err)
	}
}

func TestS3StoreListPageIntegration(t *testing.T) {
	endpoint := os.Getenv("GO_STORAGE_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("GO_STORAGE_TEST_S3_ENDPOINT is not set")
	}
	cfg := config.Config{
		StorageS3Endpoint:  endpoint,
		StorageS3Bucket:    os.Getenv("GO_STORAGE_TEST_S3_BUCKET"),
		StorageS3Region:    "us-east-1",
		AWSAccessKeyID:     os.Getenv("GO_STORAGE_TEST_S3_ACCESS_KEY"),
		AWSSecretAccessKey: os.Getenv("GO_STORAGE_TEST_S3_SECRET_KEY"),
	}
	store, err := NewS3(cfg)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "list-page-integration/" + time.Now().UTC().Format("20060102T150405.000000000") + "/"
	keys := []string{prefix + "a", prefix + "b", prefix + "c"}
	for _, key := range keys {
		if _, err := store.Put(t.Context(), key, strings.NewReader("x"), 1, "text/plain", nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for _, key := range keys {
			_ = store.Delete(context.Background(), key)
		}
	})
	first, cursor, err := store.ListPage(t.Context(), prefix, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 2 || first[0].Key != keys[0] || first[1].Key != keys[1] || cursor != keys[1] {
		t.Fatalf("first S3 page = %#v cursor=%q", first, cursor)
	}
	second, next, err := store.ListPage(t.Context(), prefix, cursor, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second) != 1 || second[0].Key != keys[2] || next != "" {
		t.Fatalf("second S3 page = %#v cursor=%q", second, next)
	}
}

func TestS3StoreCopyIntegration(t *testing.T) {
	endpoint := os.Getenv("GO_STORAGE_TEST_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("GO_STORAGE_TEST_S3_ENDPOINT is not set")
	}
	store, err := NewS3(config.Config{
		StorageS3Endpoint:  endpoint,
		StorageS3Bucket:    os.Getenv("GO_STORAGE_TEST_S3_BUCKET"),
		StorageS3Region:    "us-east-1",
		AWSAccessKeyID:     os.Getenv("GO_STORAGE_TEST_S3_ACCESS_KEY"),
		AWSSecretAccessKey: os.Getenv("GO_STORAGE_TEST_S3_SECRET_KEY"),
	})
	if err != nil {
		t.Fatal(err)
	}
	prefix := "copy-integration/" + time.Now().UTC().Format("20060102T150405.000000000") + "/"
	source, destination := prefix+"source", prefix+"destination"
	if _, err := store.Put(t.Context(), source, strings.NewReader("provider-copy"), 13, "text/plain", map[string]string{"version": "v1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = store.Delete(context.Background(), source)
		_ = store.Delete(context.Background(), destination)
	})
	result, err := store.Copy(t.Context(), source, destination)
	if err != nil {
		t.Fatal(err)
	}
	if result.ETag == "" {
		t.Fatal("provider copy returned an empty ETag")
	}
	body, info, err := store.Get(t.Context(), destination)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "provider-copy" || info.ContentType != "text/plain" {
		t.Fatalf("copied object = %q content-type=%q", raw, info.ContentType)
	}
}

func TestFileStoreMultipartStreamsParts(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key := "tenant/bucket/key/version"
	uploadID, err := store.BeginMultipart(t.Context(), key, "text/plain", "max-age=60", map[string]string{"version": "version"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.WriteMultipartPart(t.Context(), key, uploadID, 1, strings.NewReader("hello "), 6)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.WriteMultipartPart(t.Context(), key, uploadID, 2, strings.NewReader("world"), 5)
	if err != nil {
		t.Fatal(err)
	}
	result, err := store.FinishMultipart(t.Context(), key, uploadID, []minio.CompletePart{
		{PartNumber: 2, ETag: second.ETag},
		{PartNumber: 1, ETag: first.ETag},
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Size != 11 {
		t.Fatalf("multipart size = %d", result.Size)
	}
	body, _, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	raw, _ := io.ReadAll(body)
	if string(raw) != "hello world" {
		t.Fatalf("multipart body = %q", raw)
	}
	if err := store.CancelMultipart(t.Context(), key, uploadID); err != nil {
		t.Fatalf("idempotent cancel after completion: %v", err)
	}
}

func TestFileStoreMultipartProviderFenceHonorsCancellation(t *testing.T) {
	store, err := NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	key := "tenant/bucket/fenced/version"
	uploadID, err := store.BeginMultipart(t.Context(), key, "text/plain", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	unlock, err := store.lockMultipartPart(t.Context(), uploadID, 1)
	if err != nil {
		t.Fatal(err)
	}

	blockedCtx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = store.WriteMultipartPart(blockedCtx, key, uploadID, 1, strings.NewReader("stale"), 5)
	if !errors.Is(err, context.DeadlineExceeded) {
		unlock()
		t.Fatalf("blocked stale writer error = %v, want deadline exceeded", err)
	}
	terminalCtx, terminalCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer terminalCancel()
	if terminalUnlock, err := store.lockMultipartTerminal(terminalCtx, uploadID); !errors.Is(err, context.DeadlineExceeded) {
		if err == nil {
			terminalUnlock()
		}
		unlock()
		t.Fatalf("terminal operation while part is active error = %v, want deadline exceeded", err)
	}
	unlock()

	part, err := store.WriteMultipartPart(t.Context(), key, uploadID, 1, strings.NewReader("fresh"), 5)
	if err != nil || part.ETag == "" {
		t.Fatalf("write after provider fence release = %+v, %v", part, err)
	}
}

func TestS3StoreRangePreservesRangeAfterStat(t *testing.T) {
	var gotRange string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"etag"`)
		w.Header().Set("Last-Modified", "Sat, 06 Sep 2025 00:00:00 GMT")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusOK)
			return
		}
		gotRange = r.Header.Get("Range")
		w.Header().Set("Content-Length", "4")
		w.Header().Set("Content-Range", "bytes 3-6/10")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write([]byte("3456"))
	}))
	defer server.Close()
	store, err := NewS3(config.Config{
		StorageS3Endpoint: server.URL, StorageS3Bucket: "test-bucket", StorageS3Region: "us-east-1",
		AWSAccessKeyID: "access", AWSSecretAccessKey: "secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	body, info, err := store.GetRange(t.Context(), "object", 3, 6)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if gotRange != "bytes=3-6" || string(raw) != "3456" || info.Size != 10 {
		t.Fatalf("Range=%q body=%q size=%d", gotRange, raw, info.Size)
	}
}

func TestS3StoreUsesConfiguredSessionToken(t *testing.T) {
	var securityToken string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		securityToken = r.Header.Get("X-Amz-Security-Token")
		w.Header().Set("ETag", `"etag"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	store, err := NewS3(config.Config{
		StorageS3Endpoint:  server.URL,
		StorageS3Bucket:    "test-bucket",
		StorageS3Region:    "us-east-1",
		AWSAccessKeyID:     "backend-access",
		AWSSecretAccessKey: "backend-secret",
		AWSSessionToken:    "backend-session-token",
	})
	if err != nil {
		t.Fatalf("NewS3() error = %v", err)
	}
	if _, err := store.Put(t.Context(), "object", strings.NewReader("x"), 1, "application/octet-stream", nil); err != nil {
		t.Fatalf("Put() error = %v", err)
	}
	if securityToken != "backend-session-token" {
		t.Fatalf("X-Amz-Security-Token = %q", securityToken)
	}
}

func TestS3CredentialProviderUsesAWSDefaultChain(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_ACCESS_KEY", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	t.Setenv("AWS_SECRET_KEY", "")
	credentialsFile := filepath.Join(t.TempDir(), "credentials")
	if err := os.WriteFile(credentialsFile, []byte("[test-profile]\naws_access_key_id=file-access\naws_secret_access_key=file-secret\naws_session_token=file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentialsFile)
	t.Setenv("AWS_PROFILE", "test-profile")

	value, err := s3CredentialProvider(config.Config{}).Get()
	if err != nil {
		t.Fatalf("default credential chain Get() error = %v", err)
	}
	if value.AccessKeyID != "file-access" || value.SecretAccessKey != "file-secret" || value.SessionToken != "file-token" {
		t.Fatalf("default credential value = %#v", value)
	}
}
