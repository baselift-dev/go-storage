package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestAdminS3CredentialValidationAndClaims(t *testing.T) {
	if validAdminS3CredentialDescription("ab") || !validAdminS3CredentialDescription("abc") ||
		!validAdminS3CredentialDescription(strings.Repeat("界", 2000)) || validAdminS3CredentialDescription(strings.Repeat("界", 2001)) {
		t.Fatal("credential description did not enforce the native 3..2000 character range")
	}

	defaultClaims, err := adminS3CredentialClaims(nil, "tenant-a")
	if err != nil || !reflect.DeepEqual(defaultClaims, map[string]any{
		"role": "service_role", "issuer": "supabase.storage.tenant-a",
	}) {
		t.Fatalf("default claims = %#v, %v", defaultClaims, err)
	}
	claims, err := adminS3CredentialClaims(json.RawMessage(`{
		"role":"authenticated","sub":"user-a","kept":"value",
		"iss":"old","issuer":"old","exp":123,"iat":456
	}`), "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	wantClaims := map[string]any{
		"role": "authenticated", "sub": "user-a", "kept": "value",
		"issuer": "supabase.storage.tenant-a",
	}
	if !reflect.DeepEqual(claims, wantClaims) {
		t.Fatalf("normalized claims = %#v, want %#v", claims, wantClaims)
	}
	for _, raw := range []string{
		`null`, `{}`, `{"role":""}`, `{"role":"   "}`, `{"role":3}`, `{"role":"authenticated","sub":3}`,
	} {
		if _, err := adminS3CredentialClaims(json.RawMessage(raw), "tenant-a"); err == nil {
			t.Fatalf("invalid claims accepted: %s", raw)
		}
	}
	admin := NewAdmin(config.Config{AdminAPIKeys: []string{"admin-key"}}, storage.New(nil, nil, "default"))
	for name, payload := range map[string]map[string]any{
		"short description": {"description": "ab"},
		"long description":  {"description": strings.Repeat("x", 2001)},
		"missing role":      {"description": "valid", "claims": map[string]any{}},
		"empty role":        {"description": "valid", "claims": map[string]any{"role": ""}},
	} {
		t.Run(name, func(t *testing.T) {
			response := adminS3CredentialRequest(t, admin, http.MethodPost, "tenant-a", payload)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("invalid create = %d %s", response.Code, response.Body.String())
			}
		})
	}

	access, err := randomCredential(16)
	if err != nil {
		t.Fatal(err)
	}
	secret, err := randomCredential(32)
	if err != nil {
		t.Fatal(err)
	}
	if len(access) != 32 || len(secret) != 64 {
		t.Fatalf("credential lengths = access %d, secret %d", len(access), len(secret))
	}
	if _, err := hex.DecodeString(access); err != nil {
		t.Fatalf("access key is not hex: %v", err)
	}
	if _, err := hex.DecodeString(secret); err != nil {
		t.Fatalf("secret key is not hex: %v", err)
	}

	validID := uuid.NewString()
	invalidVariant := validID[:19] + "c" + validID[20:]
	if !nativeUUID(validID) || !nativeUUID(strings.ToUpper(validID)) || nativeUUID("abc123") ||
		nativeUUID(strings.ReplaceAll(validID, "-", "")) || nativeUUID(invalidVariant) {
		t.Fatal("native UUID validation does not match the canonical UUID contract")
	}
}

func TestAdminS3CredentialGoldenJSON(t *testing.T) {
	created := adminS3CredentialCreateResponse{
		ID: "59e0ddab-3e41-451c-bc42-f8bb1387381d", AccessKey: strings.Repeat("a", 32),
		SecretKey: strings.Repeat("b", 64), Description: "credential-a",
	}
	encoded, err := json.Marshal(created)
	if err != nil {
		t.Fatal(err)
	}
	wantCreate := `{"id":"59e0ddab-3e41-451c-bc42-f8bb1387381d","access_key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","secret_key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","description":"credential-a"}`
	if string(encoded) != wantCreate {
		t.Fatalf("create JSON = %s\nwant        = %s", encoded, wantCreate)
	}

	listed := []adminS3CredentialListItem{{
		ID: created.ID, Description: created.Description, AccessKey: created.AccessKey,
		CreatedAt: "2026-09-06T08:09:10.123Z",
	}}
	encoded, err = json.Marshal(listed)
	if err != nil {
		t.Fatal(err)
	}
	wantList := `[{"id":"59e0ddab-3e41-451c-bc42-f8bb1387381d","description":"credential-a","access_key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","created_at":"2026-09-06T08:09:10.123Z"}]`
	if string(encoded) != wantList {
		t.Fatalf("list JSON = %s\nwant      = %s", encoded, wantList)
	}
}

func TestAdminS3CredentialNativeContractIntegration(t *testing.T) {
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

	tenant := "admin-s3-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	const encryptionKey = "admin-s3-credential-test-encryption-key"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
			insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
			values($1,'anon',$2,'jwt','service')`, tenant, databaseURL)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, "delete from public.tenants where id=$1", tenant)
			return err
		})
	})

	service := storage.New(db, nil, "default")
	admin := NewAdmin(config.Config{
		MultiTenant: true, EncryptionKey: encryptionKey, AdminAPIKeys: []string{"admin-key"},
	}, service)

	defaultResponse := adminS3CredentialRequest(t, admin, http.MethodPost, tenant, map[string]any{
		"description": "default credential",
	})
	if defaultResponse.Code != http.StatusCreated {
		t.Fatalf("default credential create = %d %s", defaultResponse.Code, defaultResponse.Body.String())
	}
	var defaultCredential adminS3CredentialCreateResponse
	if err := json.Unmarshal(defaultResponse.Body.Bytes(), &defaultCredential); err != nil {
		t.Fatal(err)
	}
	if len(defaultCredential.AccessKey) != 32 || len(defaultCredential.SecretKey) != 64 {
		t.Fatalf("created key lengths = %d/%d", len(defaultCredential.AccessKey), len(defaultCredential.SecretKey))
	}

	// Exercise the actual S3 protocol verifier, not just the database row: a
	// credential created without claims must authorize as service_role.
	dataServer := New(config.Config{
		TenantID: tenant, EncryptionKey: encryptionKey, S3ProtocolEnabled: true,
	}, storage.New(db, nil, tenant))
	s3Request := signedAdminS3Request(t, defaultCredential.AccessKey, defaultCredential.SecretKey)
	s3Response := httptest.NewRecorder()
	dataServer.Handler().ServeHTTP(s3Response, s3Request)
	if s3Response.Code != http.StatusOK || !strings.Contains(s3Response.Body.String(), "ListAllMyBucketsResult") {
		t.Fatalf("default dynamic credential S3 request = %d %s", s3Response.Code, s3Response.Body.String())
	}

	customResponse := adminS3CredentialRequest(t, admin, http.MethodPost, tenant, map[string]any{
		"description": "custom credential",
		"claims": map[string]any{
			"role": "authenticated", "sub": "user-a", "kept": "value",
			"iss": "old", "issuer": "old", "exp": 123, "iat": 456,
		},
	})
	if customResponse.Code != http.StatusCreated {
		t.Fatalf("custom credential create = %d %s", customResponse.Code, customResponse.Body.String())
	}
	var customCredential adminS3CredentialCreateResponse
	if err := json.Unmarshal(customResponse.Body.Bytes(), &customCredential); err != nil {
		t.Fatal(err)
	}
	var storedClaims map[string]any
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var raw []byte
		if err := tx.QueryRow(t.Context(), "select claims from public.tenants_s3_credentials where tenant_id=$1 and access_key=$2", tenant, customCredential.AccessKey).Scan(&raw); err != nil {
			return err
		}
		return json.Unmarshal(raw, &storedClaims)
	}); err != nil {
		t.Fatal(err)
	}
	if storedClaims["role"] != "authenticated" || storedClaims["sub"] != "user-a" || storedClaims["kept"] != "value" || storedClaims["issuer"] != "supabase.storage."+tenant {
		t.Fatalf("stored custom claims = %#v", storedClaims)
	}
	for _, removed := range []string{"iss", "exp", "iat"} {
		if _, exists := storedClaims[removed]; exists {
			t.Fatalf("reserved claim %q was retained: %#v", removed, storedClaims)
		}
	}

	listResponse := adminS3CredentialRequest(t, admin, http.MethodGet, tenant, nil)
	if listResponse.Code != http.StatusOK {
		t.Fatalf("credential list = %d %s", listResponse.Code, listResponse.Body.String())
	}
	var listed []adminS3CredentialListItem
	if err := json.Unmarshal(listResponse.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed) != 2 || listed[0].ID == "" || listed[0].Description == "" || listed[0].AccessKey == "" || listed[0].CreatedAt == "" {
		t.Fatalf("credential list shape = %#v", listed)
	}

	invalidDelete := adminS3CredentialRequest(t, admin, http.MethodDelete, tenant, map[string]any{"id": "abc123"})
	if invalidDelete.Code != http.StatusBadRequest {
		t.Fatalf("invalid UUID delete = %d %s", invalidDelete.Code, invalidDelete.Body.String())
	}
	missingDelete := adminS3CredentialRequest(t, admin, http.MethodDelete, tenant, map[string]any{"id": uuid.NewString()})
	if missingDelete.Code != http.StatusNoContent {
		t.Fatalf("missing UUID delete = %d %s", missingDelete.Code, missingDelete.Body.String())
	}

	var current int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if err := tx.QueryRow(t.Context(), "select count(*) from public.tenants_s3_credentials where tenant_id=$1", tenant).Scan(&current); err != nil {
			return err
		}
		encrypted, err := auth.EncryptOpenSSL("fixture-secret", encryptionKey)
		if err != nil {
			return err
		}
		for i := current; i < adminS3CredentialLimit-1; i++ {
			access := fmt.Sprintf("%032x", i+1)
			if _, err := tx.Exec(t.Context(), `
				insert into public.tenants_s3_credentials(tenant_id,description,access_key,secret_key,claims)
				values($1,$2,$3,$4,'{"role":"service_role"}'::json)`, tenant, fmt.Sprintf("fixture-%d", i), access, encrypted); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	const contenders = 8
	responses := make(chan *httptest.ResponseRecorder, contenders)
	var wait sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			responses <- adminS3CredentialRequest(t, admin, http.MethodPost, tenant, map[string]any{
				"description": fmt.Sprintf("concurrent-%d", i),
			})
		}(i)
	}
	wait.Wait()
	close(responses)
	created, rejected := 0, 0
	for response := range responses {
		switch response.Code {
		case http.StatusCreated:
			created++
		case http.StatusBadRequest:
			if !strings.Contains(response.Body.String(), `"error":"MaximumCredentialsLimit"`) {
				t.Fatalf("unexpected rejected create = %s", response.Body.String())
			}
			rejected++
		default:
			t.Fatalf("concurrent create = %d %s", response.Code, response.Body.String())
		}
	}
	if created != 1 || rejected != contenders-1 {
		t.Fatalf("concurrent limit results = %d created, %d rejected", created, rejected)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select count(*) from public.tenants_s3_credentials where tenant_id=$1", tenant).Scan(&current)
	}); err != nil {
		t.Fatal(err)
	}
	if current != adminS3CredentialLimit {
		t.Fatalf("credential count after concurrent create = %d", current)
	}
}

func adminS3CredentialRequest(t *testing.T, server *Server, method, tenant string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var payload bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&payload).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(method, "/s3/"+tenant+"/credentials", &payload)
	request.Header.Set("apikey", "admin-key")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

func signedAdminS3Request(t *testing.T, accessKey, secretKey string) *http.Request {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "http://storage.test/s3", nil)
	emptyHash := fmt.Sprintf("%x", sha256.Sum256(nil))
	request.Header.Set("X-Amz-Content-Sha256", emptyHash)
	if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{
		AccessKeyID: accessKey, SecretAccessKey: secretKey,
	}, request, emptyHash, "s3", "us-east-1", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	return request
}
