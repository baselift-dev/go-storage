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
	"github.com/zhangjunzhao/go-storage/internal/contract"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestRESTMissingBucketAndObjectCodesIntegration(t *testing.T) {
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
	service := storage.New(db, fileStore, "rest-error-contract-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	bucket := "rest-errors-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	missingBucket := bucket + "-missing"
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Upload(t.Context(), claims, bucket, "existing.txt", bytes.NewBufferString("first"), 5, "text/plain", "no-cache", false); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, cleanupErr := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return cleanupErr
		})
	})

	const jwtSecret = "rest-error-contract-secret"
	token, err := auth.MintRoleToken(jwtSecret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	handler := New(config.Config{JWTSecret: jwtSecret, JWTAlgorithm: "HS256"}, service).Handler()
	tests := []struct {
		name, method, path, body, contentType, wantStatus, wantError, wantCode string
		withoutAuth                                                            bool
	}{
		{name: "get missing bucket", method: http.MethodGet, path: "/bucket/" + missingBucket, wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket"},
		{name: "delete missing bucket", method: http.MethodDelete, path: "/bucket/" + missingBucket, wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket"},
		{name: "object endpoint missing bucket", method: http.MethodGet, path: "/object/authenticated/" + missingBucket + "/missing.txt", wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket"},
		{name: "object endpoint missing object", method: http.MethodGet, path: "/object/authenticated/" + bucket + "/missing.txt", wantStatus: "404", wantError: "not_found", wantCode: "NoSuchKey"},
		{name: "canonical route hides private bucket", method: http.MethodGet, path: "/object/" + bucket + "/missing.txt", wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket", withoutAuth: true},
		{name: "public route hides private bucket", method: http.MethodGet, path: "/object/public/" + bucket + "/missing.txt", wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket", withoutAuth: true},
		{name: "public info route hides private bucket", method: http.MethodGet, path: "/object/info/public/" + bucket + "/missing.txt", wantStatus: "404", wantError: "Bucket not found", wantCode: "NoSuchBucket", withoutAuth: true},
		{name: "duplicate bucket", method: http.MethodPost, path: "/bucket", body: `{"id":"` + bucket + `","name":"` + bucket + `"}`, contentType: "application/json", wantStatus: "409", wantError: "Duplicate", wantCode: "BucketAlreadyExists"},
		{name: "duplicate object", method: http.MethodPost, path: "/object/" + bucket + "/existing.txt", body: "again", contentType: "text/plain", wantStatus: "409", wantError: "Duplicate", wantCode: "KeyAlreadyExists"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			if !tt.withoutAuth {
				request.Header.Set("Authorization", "Bearer "+token)
			}
			if tt.contentType != "" {
				request.Header.Set("Content-Type", tt.contentType)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("HTTP status = %d, body=%q", response.Code, response.Body.String())
			}
			var payload contract.Error
			if err := json.Unmarshal(response.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if payload.StatusCode != tt.wantStatus || payload.Error != tt.wantError || payload.Code != tt.wantCode {
				t.Fatalf("response = %#v", payload)
			}
		})
	}
}
