package jwks

import (
	"context"
	"encoding/base64"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestGenerateURLSigningJWKTypes(t *testing.T) {
	hs, err := generateURLSigningJWK("HS512")
	if err != nil {
		t.Fatal(err)
	}
	secret, err := base64.RawURLEncoding.DecodeString(hs.K)
	if err != nil {
		t.Fatal(err)
	}
	if hs.Kty != "oct" || hs.Alg != "HS512" || hs.Use != "sig" || len(secret) != 64 {
		t.Fatalf("generated HS512 JWK = %#v, secret bytes=%d", hs, len(secret))
	}
	hsKey, err := auth.ObjectSigningKeyFromJWK(hs)
	if err != nil || hsKey.Secret == "" || hsKey.JWK != nil {
		t.Fatalf("converted HS512 key = %#v, err=%v", hsKey, err)
	}

	ec, err := generateURLSigningJWK("es256")
	if err != nil {
		t.Fatal(err)
	}
	if ec.Kty != "EC" || ec.Alg != "ES256" || ec.Crv != "P-256" || ec.X == "" || ec.Y == "" || ec.D == "" {
		t.Fatalf("generated ES256 JWK = %#v", ec)
	}
	ec.Kid = "generated-es256"
	ecKey, err := auth.ObjectSigningKeyFromJWK(ec)
	if err != nil {
		t.Fatal(err)
	}
	token, err := auth.MintObjectTokenWithKey(ecKey, "bucket/object", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.VerifyObjectTokenWithKey(token, ecKey, "bucket/object", "download"); err != nil {
		t.Fatalf("generated ES256 key did not round-trip: %v", err)
	}

	if _, err := generateURLSigningJWK("RS256"); err == nil {
		t.Fatal("unsupported URL-signing JWK type was accepted")
	}
}

func TestNormalizeURLSigningJWKType(t *testing.T) {
	for input, want := range map[string]string{
		"": "HS512", " hs512 ": "HS512", "es256": "ES256",
	} {
		got, err := NormalizeURLSigningJWKType(input)
		if err != nil || got != want {
			t.Fatalf("NormalizeURLSigningJWKType(%q) = %q, %v; want %q", input, got, err, want)
		}
	}
	if _, err := NormalizeURLSigningJWKType("RS256"); err == nil {
		t.Fatal("NormalizeURLSigningJWKType accepted RS256")
	}
}

// This test owns one uniquely named public.tenants row. Point
// GO_STORAGE_TEST_DATABASE_URL at a disposable PostgreSQL database.
func TestURLSigningKeyLifecycleTypesIntegration(t *testing.T) {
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

	tenantID := "jwk-types-" + uuid.NewString()
	const encryptionKey = "jwk-types-integration-encryption-key"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values($1,'anon','postgres://unused','jwt','service')`, tenantID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, err := tx.Exec(cleanupCtx, "delete from public.tenants where id=$1", tenantID)
			return err
		})
	})

	esKID, created, err := EnsureURLSigningKeyWithType(t.Context(), db, tenantID, encryptionKey, "ES256")
	if err != nil || !created {
		t.Fatalf("ensure ES256 = kid %q, created %v, err %v", esKID, created, err)
	}
	esKey, ok, err := URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || esKey.Algorithm != "ES256" || esKey.JWK == nil || esKey.JWK.D == "" {
		t.Fatalf("load ES256 = %#v, ok %v, err %v", esKey, ok, err)
	}
	token, err := auth.MintObjectTokenWithKey(esKey, "bucket/es", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.VerifyObjectTokenWithKey(token, esKey, "bucket/es", "download"); err != nil {
		t.Fatalf("persisted ES256 key did not round-trip: %v", err)
	}

	sameKID, created, err := EnsureURLSigningKeyWithType(t.Context(), db, tenantID, encryptionKey, "HS512")
	if err != nil || created || sameKID != esKID {
		t.Fatalf("idempotent ensure = kid %q, created %v, err %v; want existing %q", sameKID, created, err, esKID)
	}

	oldKID, hsKID, err := RollURLSigningKeyWithType(t.Context(), db, tenantID, encryptionKey, "HS512")
	if err != nil || oldKID != esKID || hsKID == "" || hsKID == esKID {
		t.Fatalf("roll to HS512 = old %q, new %q, err %v", oldKID, hsKID, err)
	}
	hsKey, ok, err := URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || hsKey.Algorithm != "HS512" || len(hsKey.Secret) != 64 || hsKey.JWK != nil {
		t.Fatalf("load HS512 = %#v, ok %v, err %v", hsKey, ok, err)
	}

	oldKID, defaultKID, err := RollURLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || oldKID != hsKID || defaultKID == "" {
		t.Fatalf("legacy HS512 roll wrapper = old %q, new %q, err %v", oldKID, defaultKID, err)
	}
	defaultKey, ok, err := URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || defaultKey.Algorithm != "HS512" {
		t.Fatalf("legacy wrapper loaded key = %#v, ok %v, err %v", defaultKey, ok, err)
	}
}
