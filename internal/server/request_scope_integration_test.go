package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestHTTPRequestScopeDrivesNativeObjectRLSPoliciesIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const (
		tenant = "request-scope-tenant"
		bucket = "request-scope-bucket"
		secret = "request-scope-secret"
		anon   = "request-scope-anon-key"
		host   = "storage.example.test"
	)
	service := storage.New(db, fileStore, tenant)
	serviceClaims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	if err := service.CreateBucket(t.Context(), serviceClaims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Upload(t.Context(), serviceClaims, bucket, "seed.txt", strings.NewReader("seed"), 4, "text/plain", "", false); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
create policy request_scope_select on storage.objects for select to authenticated
using (
  current_setting('request.jwt.claim.role',true)='authenticated'
  and current_setting('request.jwt',true)<>''
  and current_setting('request.headers',true)::jsonb->>'host'='storage.example.test'
  and current_setting('request.headers',true)::jsonb->>'x-policy'='allowed'
  and (
    (storage.allow_only_operation('object.list')
      and current_setting('request.method',true)='POST'
      and current_setting('request.path',true)='/object/list/request-scope-bucket'
      and (current_setting('request.headers',true)::jsonb->>'content-length')::int>0)
    or
    (storage.allow_only_operation('storage.object.get_authenticated')
      and current_setting('request.method',true)='GET'
      and current_setting('request.path',true)='/object/authenticated/request-scope-bucket/seed.txt')
    or
    (storage.allow_only_operation('object.head_authenticated_info')
      and current_setting('request.method',true)='HEAD'
      and current_setting('request.path',true) in (
        '/object/authenticated/request-scope-bucket/seed.txt',
        '/object/request-scope-bucket/seed.txt'
      ))
    or
    (storage.allow_only_operation('object.get_authenticated_info')
      and current_setting('request.method',true)='GET'
      and current_setting('request.path',true)='/object/info/authenticated/request-scope-bucket/seed.txt')
  )
);
create policy request_scope_s3_select on storage.objects for select to authenticated
using (
  storage.allow_only_operation('s3.object.get')
  and current_setting('request.jwt',true)<>''
  and current_setting('request.jwt',true)=current_setting('request.headers',true)::jsonb->>'x-amz-security-token'
  and current_setting('request.method',true)='GET'
  and current_setting('request.path',true)='/s3/request-scope-bucket/seed.txt'
);
create policy request_scope_insert on storage.objects for insert to authenticated
with check (
  storage.allow_only_operation('object.upload')
  and current_setting('request.method',true)='POST'
  and current_setting('request.path',true)='/object/request-scope-bucket/upload.txt'
  and current_setting('request.headers',true)::jsonb->>'host'='storage.example.test'
  and current_setting('request.headers',true)::jsonb->>'x-policy'='allowed'
  and current_setting('request.headers',true)::jsonb->>'content-length'='6'
)`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	token, err := auth.MintRoleToken(secret, "authenticated")
	if err != nil {
		t.Fatal(err)
	}
	api := New(config.Config{TenantID: tenant, AnonKey: anon, JWTSecret: secret, JWTAlgorithm: "HS256", S3ProtocolEnabled: true}, service)
	request := func(method, path, body string, policyHeader bool) *httptest.ResponseRecorder {
		t.Helper()
		var reader *strings.Reader
		if body != "" {
			reader = strings.NewReader(body)
		} else {
			reader = strings.NewReader("")
		}
		req := httptest.NewRequest(method, path, reader)
		req.Host = host
		req.Header.Set("Authorization", "Bearer "+token)
		if policyHeader {
			req.Header.Set("X-Policy", "allowed")
		}
		if method == http.MethodPost && strings.HasPrefix(path, "/object/") && !strings.HasPrefix(path, "/object/list/") {
			req.Header.Set("Content-Type", "text/plain")
		}
		response := httptest.NewRecorder()
		api.Handler().ServeHTTP(response, req)
		return response
	}

	blocked := request(http.MethodPost, "/object/list/"+bucket, `{"prefix":""}`, false)
	if strings.Contains(blocked.Body.String(), "seed.txt") {
		t.Fatalf("list without request header bypassed RLS: %d %q", blocked.Code, blocked.Body.String())
	}
	listed := request(http.MethodPost, "/object/list/"+bucket, `{"prefix":""}`, true)
	if listed.Code != http.StatusOK || !strings.Contains(listed.Body.String(), "seed.txt") {
		t.Fatalf("operation-scoped list status=%d body=%q", listed.Code, listed.Body.String())
	}
	got := request(http.MethodGet, "/object/authenticated/"+bucket+"/seed.txt", "", true)
	if got.Code != http.StatusOK || got.Body.String() != "seed" {
		t.Fatalf("operation-scoped get status=%d body=%q", got.Code, got.Body.String())
	}
	for _, path := range []string{
		"/object/authenticated/" + bucket + "/seed.txt",
		"/object/" + bucket + "/seed.txt",
	} {
		head := request(http.MethodHead, path, "", true)
		if head.Code != http.StatusOK {
			t.Fatalf("operation-scoped HEAD %s status=%d body=%q", path, head.Code, head.Body.String())
		}
	}
	info := request(http.MethodGet, "/object/info/authenticated/"+bucket+"/seed.txt", "", true)
	if info.Code != http.StatusOK || !strings.Contains(info.Body.String(), "seed.txt") {
		t.Fatalf("operation-scoped info status=%d body=%q", info.Code, info.Body.String())
	}
	s3Request := signedS3HeaderRequest(t, http.MethodGet, "http://"+host+"/s3/"+bucket+"/seed.txt", tenant, anon, token)
	s3Response := httptest.NewRecorder()
	api.Handler().ServeHTTP(s3Response, s3Request)
	if s3Response.Code != http.StatusOK || s3Response.Body.String() != "seed" {
		t.Fatalf("session-token scoped S3 get status=%d body=%q", s3Response.Code, s3Response.Body.String())
	}
	uploaded := request(http.MethodPost, "/object/"+bucket+"/upload.txt", "upload", true)
	if uploaded.Code != http.StatusOK {
		t.Fatalf("operation-scoped upload status=%d body=%q", uploaded.Code, uploaded.Body.String())
	}
	var uploadedRows int
	if err := db.Super(context.Background(), func(tx pgx.Tx) error {
		return tx.QueryRow(context.Background(), `select count(*) from storage.objects where bucket_id=$1 and name='upload.txt'`, bucket).Scan(&uploadedRows)
	}); err != nil {
		t.Fatal(err)
	}
	if uploadedRows != 1 {
		t.Fatalf("operation-scoped upload persisted %d rows", uploadedRows)
	}
}
