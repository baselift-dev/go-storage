package server

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// This test is opt-in because it migrates GO_STORAGE_TEST_DATABASE_URL. Use a
// disposable database, never a shared development database.
func TestNativeControlPlaneTakeoverIntegration(t *testing.T) {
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

	const encryptionKey = "native-control-integration-key"
	tenantID := "native-" + uuid.NewString()
	adminTenantID := "admin-" + uuid.NewString()
	t.Cleanup(func() {
		_ = db.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "delete from public.tenants where id=any($1::text[])", []string{tenantID, adminTenantID})
			return err
		})
	})

	legacySecret := []byte("legacy-static-jwk-secret")
	dynamicSecret := []byte("dynamic-native-jwk-secret")
	poolURL1 := databaseURL + "&application_name=native_pool_1"
	poolURL2 := databaseURL + "&application_name=native_pool_2"
	legacyJWKS, _ := json.Marshal(map[string]any{"keys": []any{map[string]any{
		"kty": "oct", "kid": "legacy-key", "alg": "HS512",
		"k": base64.RawURLEncoding.EncodeToString(legacySecret),
	}}})
	encrypted := func(value string) string {
		encoded, encryptErr := auth.EncryptOpenSSL(value, encryptionKey)
		if encryptErr != nil {
			t.Fatal(encryptErr)
		}
		return encoded
	}
	dynamicID := uuid.New()
	dynamicContent, _ := json.Marshal(map[string]any{
		"kty": "oct", "alg": "HS512", "k": base64.RawURLEncoding.EncodeToString(dynamicSecret),
	})
	urlID := uuid.New()
	urlSecret := []byte("url-signing-secret-with-sufficient-entropy")
	urlContent, _ := json.Marshal(map[string]any{
		"kty": "oct", "alg": "HS512", "use": "sig", "k": base64.RawURLEncoding.EncodeToString(urlSecret),
	})
	accessKey := "access-" + uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
insert into public.tenants(
 id,anon_key,database_url,database_pool_url,max_connections,jwt_secret,service_key,jwks,feature_s3_protocol
) values($1,$2,$3,$4,3,$5,$6,$7::jsonb,true)`, tenantID,
			encrypted("native-anon"), encrypted(databaseURL), encrypted(poolURL1), encrypted("legacy-jwt-secret"),
			encrypted("native-service"), string(legacyJWKS)); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into public.tenants_jwks(id,tenant_id,kind,content,active)
values($1,$2,'auth-provider',$3,true),($4,$2,$5,$6,true)`,
			dynamicID, tenantID, encrypted(string(dynamicContent)), urlID, jwks.URLSigningKind, encrypted(string(urlContent))); err != nil {
			return err
		}
		claims, _ := json.Marshal(map[string]any{})
		_, err := tx.Exec(t.Context(), `
insert into public.tenants_s3_credentials(tenant_id,description,access_key,secret_key,claims)
values($1,'integration credential',$2,$3,$4::json)`, tenantID, accessKey, encrypted("native-s3-secret"), string(claims))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	service := storage.New(db, nil, "default")
	cfg := config.Config{
		MultiTenant:                 true,
		RequestXForwardedHostRegexp: regexp.MustCompile(`^([^.]+)\.storage\.test$`),
		DatabaseURL:                 databaseURL,
		EncryptionKey:               encryptionKey,
		JWTAlgorithm:                "HS256",
		S3ProtocolEnabled:           true,
	}
	root := New(cfg, service)
	defer root.invalidateTenant(tenantID)
	request := httptest.NewRequest(http.MethodGet, "http://storage.test/status", nil)
	request.Header.Set("X-Forwarded-Host", tenantID+".storage.test")
	tenantServer, err := root.tenantServer(request)
	if err != nil {
		t.Fatal(err)
	}
	if tenantServer.config.AnonKey != "native-anon" || tenantServer.config.JWTSecret != "legacy-jwt-secret" {
		t.Fatalf("native tenant secrets were not decrypted: %#v", tenantServer.config)
	}
	if tenantServer.config.DatabaseURL != poolURL1 || tenantServer.service.Database().MaxConnections() != 3 {
		t.Fatalf("native pool config = url:%q max:%d", tenantServer.config.DatabaseURL, tenantServer.service.Database().MaxConnections())
	}
	dynamicKID := "auth-provider_" + dynamicID.String()
	token := integrationHMACToken(t, dynamicKID, dynamicSecret)
	claims, err := tenantServer.parseBearer("Bearer " + token)
	if err != nil || claims.Role != "authenticated" {
		t.Fatalf("dynamic native JWK verification = %#v, %v", claims, err)
	}
	legacyToken := integrationHMACToken(t, "legacy-key", legacySecret)
	if _, err := tenantServer.parseBearer("Bearer " + legacyToken); err != nil {
		t.Fatalf("static public.tenants.jwks verification: %v", err)
	}
	key, err := tenantServer.objectSigningKey(t.Context())
	if err != nil || key.KID != jwks.URLSigningKind+"_"+urlID.String() || key.Secret != string(urlSecret) || key.Algorithm != "HS512" {
		t.Fatalf("native URL signing key = %#v, %v", key, err)
	}
	_, secret, credentialClaims, ok := tenantServer.resolveS3ProtocolCredentials(t.Context(), accessKey)
	if !ok || secret != "native-s3-secret" || credentialClaims.Role != "anon" {
		t.Fatalf("native S3 credential = secret:%q claims:%#v ok:%v", secret, credentialClaims, ok)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "update public.tenants set database_pool_url=$2,max_connections=4 where id=$1", tenantID, encrypted(poolURL2))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	secondTenantServer, err := root.tenantServer(request)
	if err != nil {
		t.Fatal(err)
	}
	if secondTenantServer.config.DatabaseURL != poolURL2 || secondTenantServer.service.Database().MaxConnections() != 4 || secondTenantServer.service == tenantServer.service {
		t.Fatalf("pool update did not switch cache entry: url=%q max=%d same=%v", secondTenantServer.config.DatabaseURL, secondTenantServer.service.Database().MaxConnections(), secondTenantServer.service == tenantServer.service)
	}

	admin := NewAdmin(config.Config{MultiTenant: true, DatabaseURL: databaseURL, EncryptionKey: encryptionKey, AdminAPIKeys: []string{"admin-key"}}, service)
	body := map[string]any{
		"anonKey": "go-anon", "databaseUrl": databaseURL, "jwtSecret": "go-jwt", "serviceKey": "go-service",
		"features": map[string]any{"s3Protocol": map[string]any{"enabled": true}},
	}
	rawBody, _ := json.Marshal(body)
	adminRequest := httptest.NewRequest(http.MethodPost, "/tenants/"+adminTenantID, bytes.NewReader(rawBody))
	adminRequest.Header.Set("apikey", "admin-key")
	response := httptest.NewRecorder()
	admin.Handler().ServeHTTP(response, adminRequest)
	if response.Code != http.StatusCreated {
		t.Fatalf("Admin create = %d %q", response.Code, response.Body.String())
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var anon, databaseValue, jwt, serviceValue string
		var signingKeys int
		if err := tx.QueryRow(t.Context(), `
select anon_key,database_url,jwt_secret,service_key,
       (select count(*) from public.tenants_jwks j where j.tenant_id=t.id and j.kind=$2 and j.active)
from public.tenants t where id=$1`, adminTenantID, jwks.URLSigningKind).
			Scan(&anon, &databaseValue, &jwt, &serviceValue, &signingKeys); err != nil {
			return err
		}
		for name, encoded := range map[string]string{"anon": anon, "database": databaseValue, "jwt": jwt, "service": serviceValue} {
			if encoded == body[map[string]string{"anon": "anonKey", "database": "databaseUrl", "jwt": "jwtSecret", "service": "serviceKey"}[name]] {
				t.Fatalf("Admin stored %s as plaintext", name)
			}
		}
		if got, err := auth.DecryptOpenSSL(anon, encryptionKey); err != nil || got != "go-anon" {
			t.Fatalf("independent native decrypt = %q, %v", got, err)
		}
		if signingKeys != 1 {
			t.Fatalf("Admin signing keys = %d, want 1", signingKeys)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	publicRSA := map[string]any{"kty": "RSA", "n": "AQ", "e": "AQAB"}
	kid, err := jwks.Add(t.Context(), db, adminTenantID, "rsa-provider", encryptionKey, publicRSA)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(kid[len("rsa-provider_"):]); err != nil {
		t.Fatalf("native RSA kid = %q", kid)
	}
}

func integrationHMACToken(t *testing.T, kid string, secret []byte) string {
	t.Helper()
	header, _ := json.Marshal(map[string]any{"alg": "HS512", "typ": "JWT", "kid": kid})
	payload, _ := json.Marshal(map[string]any{"role": "authenticated", "sub": "native-user"})
	encodedHeader := base64.RawURLEncoding.EncodeToString(header)
	encodedPayload := base64.RawURLEncoding.EncodeToString(payload)
	message := encodedHeader + "." + encodedPayload
	mac := hmac.New(sha512.New, secret)
	_, _ = mac.Write([]byte(message))
	return message + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}
