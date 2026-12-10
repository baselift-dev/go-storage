package server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

func TestTenantDeleteObjectsLimitRejectsBeforeStorage(t *testing.T) {
	const secret = "tenant-secret"
	limit := 1
	token, err := auth.MintRoleToken(secret, "authenticated")
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{config: config.Config{JWTSecret: secret, JWTAlgorithm: "HS256", TenantDeleteObjectsLimit: &limit, RequestHardLimitsEnabled: true}}
	request := httptest.NewRequest(http.MethodDelete, "/object/bucket", bytes.NewBufferString(`{"prefixes":["a","b"]}`))
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	server.handleBulkDelete(response, request, "bucket")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("bulk delete status = %d, body=%q", response.Code, response.Body.String())
	}
}

func TestUploadBodyLimitUsesTenantValue(t *testing.T) {
	limit := int64(123)
	server := &Server{config: config.Config{TenantFileSizeLimit: &limit}}
	if got := server.uploadBodyLimit(); got != limit {
		t.Fatalf("upload body limit = %d, want %d", got, limit)
	}
}

func TestStandardUploadLimitUsesLowerNativeCeiling(t *testing.T) {
	server := &Server{config: config.Config{UploadFileSizeLimit: 500, UploadFileSizeLimitStandard: 50}}
	if got := server.standardUploadBodyLimit(); got != 50 {
		t.Fatalf("standard upload body limit = %d, want 50", got)
	}
	tenantLimit := int64(25)
	server.config.TenantFileSizeLimit = &tenantLimit
	if got := server.standardUploadBodyLimit(); got != 25 {
		t.Fatalf("tenant standard upload body limit = %d, want 25", got)
	}
}

func TestPresignedPostRejectsBodyBeforeMultipartSpool(t *testing.T) {
	limit := int64(8)
	server := &Server{config: config.Config{TenantFileSizeLimit: &limit}}
	request := httptest.NewRequest(http.MethodPost, "/s3/bucket", http.NoBody)
	request.Header.Set("Content-Type", "multipart/form-data; boundary=test")
	request.ContentLength = limit + (1 << 20) + 1
	response := httptest.NewRecorder()
	server.handleS3PresignedPost(response, request)
	if response.Code != http.StatusRequestEntityTooLarge || !bytes.Contains(response.Body.Bytes(), []byte("<Code>EntityTooLarge</Code>")) {
		t.Fatalf("presigned POST response = %d %q", response.Code, response.Body.String())
	}
}

func TestTenantDeleteObjectsLimitAppliesToS3BulkDelete(t *testing.T) {
	limit := 1
	server := &Server{config: config.Config{TenantDeleteObjectsLimit: &limit, RequestHardLimitsEnabled: true}}
	request := httptest.NewRequest(http.MethodPost, "/s3/bucket?delete", bytes.NewBufferString(`<Delete><Object><Key>a</Key></Object><Object><Key>b</Key></Object></Delete>`))
	response := httptest.NewRecorder()
	server.handleS3Bucket(response, request, auth.Claims{Raw: map[string]any{}}, "bucket")
	if response.Code != http.StatusBadRequest {
		t.Fatalf("S3 bulk delete status = %d, body=%q", response.Code, response.Body.String())
	}
}

func TestDeleteObjectsLimitUsesNativeGateAndDefault(t *testing.T) {
	configured := 7
	server := &Server{config: config.Config{TenantDeleteObjectsLimit: &configured}}
	if _, enabled := server.deleteObjectsLimit(); enabled {
		t.Fatal("tenant delete limit applied while REQUEST_HARD_LIMITS_ENABLED=false")
	}
	server.config.RequestHardLimitsEnabled = true
	if limit, enabled := server.deleteObjectsLimit(); !enabled || limit != configured {
		t.Fatalf("configured delete limit = (%d,%v), want (7,true)", limit, enabled)
	}
	server.config.TenantDeleteObjectsLimit = nil
	if limit, enabled := server.deleteObjectsLimit(); !enabled || limit != 1000 {
		t.Fatalf("default delete limit = (%d,%v), want (1000,true)", limit, enabled)
	}
}
