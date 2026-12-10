package server

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestWriteNativeTenantUsesConfiguredES256SigningKeyIntegration(t *testing.T) {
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

	tenantID := "admin-es256-" + uuid.NewString()
	const encryptionKey = "admin-es256-integration-encryption-key"
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, err := tx.Exec(cleanupCtx, "delete from public.tenants where id=$1", tenantID)
			return err
		})
	})

	service := storage.New(db, nil, "default")
	admin := NewAdmin(config.Config{
		MultiTenant:       true,
		DatabaseURL:       databaseURL,
		EncryptionKey:     encryptionKey,
		URLSigningJWKType: "ES256",
	}, service)
	body := map[string]any{
		"anonKey": "anon", "databaseUrl": databaseURL,
		"jwtSecret": "jwt", "serviceKey": "service",
	}
	if err := admin.writeNativeTenant(t.Context(), tenantID, body, false); err != nil {
		t.Fatal(err)
	}
	key, ok, err := jwks.URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || key.Algorithm != "ES256" || key.JWK == nil || key.JWK.D == "" {
		t.Fatalf("native tenant URL-signing key = %#v, ok %v, err %v", key, ok, err)
	}
	token, err := auth.MintObjectTokenWithKey(key, "bucket/admin", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := auth.VerifyObjectTokenWithKey(token, key, "bucket/admin", "download"); err != nil {
		t.Fatalf("tenant ES256 key did not sign and verify: %v", err)
	}
}
