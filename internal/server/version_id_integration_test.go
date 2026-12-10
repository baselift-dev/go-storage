package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// This test owns one uniquely named bucket in GO_STORAGE_TEST_DATABASE_URL.
// It verifies the dark-versioning contract: versionId pins the single current
// row and must never turn a stale signed URL or DELETE into an operation on a
// replacement version.
func TestRESTVersionIDPinsCurrentObjectIntegration(t *testing.T) {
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
	service := storage.New(db, fileStore, "version-pin-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	bucket := "version-pin-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket, Public: true}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	first, err := service.Upload(t.Context(), claims, bucket, "object.txt", strings.NewReader("first"), 5, "text/plain", "", false)
	if err != nil {
		t.Fatal(err)
	}
	const secret = "version-pin-jwt-secret"
	bearer, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Config{JWTSecret: secret, JWTAlgorithm: "HS256"}, service)

	request := httptest.NewRequest(http.MethodGet, "/object/public/"+bucket+"/object.txt?versionId="+first.Version, nil)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Body.String() != "first" {
		t.Fatalf("current-version GET = %d %q", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodPost, "/object/sign/"+bucket+"/object.txt", bytes.NewBufferString(`{"expiresIn":600,"versionId":"`+first.Version+`"}`))
	request.Header.Set("Authorization", "Bearer "+bearer)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("mint pinned signed URL = %d %q", response.Code, response.Body.String())
	}
	var signed struct {
		SignedURL string `json:"signedURL"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &signed); err != nil || signed.SignedURL == "" {
		t.Fatalf("decode signed URL = %#v, %v", signed, err)
	}

	second, err := service.Upload(t.Context(), claims, bucket, "object.txt", strings.NewReader("second"), 6, "text/plain", "", true)
	if err != nil {
		t.Fatal(err)
	}
	request = httptest.NewRequest(http.MethodGet, signed.SignedURL, nil)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("stale pinned signed GET = %d %q", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodDelete, "/object/"+bucket+"/object.txt?versionId="+first.Version, nil)
	request.Header.Set("Authorization", "Bearer "+bearer)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("stale pinned DELETE = %d %q", response.Code, response.Body.String())
	}
	current, err := service.GetObjectMetadata(t.Context(), claims, bucket, "object.txt", false)
	if err != nil || current.Version != second.Version {
		t.Fatalf("stale delete changed current object = %#v, %v", current, err)
	}

	request = httptest.NewRequest(http.MethodDelete, "/object/"+bucket+"/object.txt?versionId="+second.Version, nil)
	request.Header.Set("Authorization", "Bearer "+bearer)
	response = httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("current pinned DELETE = %d %q", response.Code, response.Body.String())
	}
}
