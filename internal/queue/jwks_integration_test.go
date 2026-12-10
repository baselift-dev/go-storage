package queue

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
)

// This test owns one tenant and its pg-boss jobs in a disposable database.
func TestJWKQueueUsesConfiguredES256TypeIntegration(t *testing.T) {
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

	tenantID := "jwk-queue-es256-" + uuid.NewString()
	legacyTenantID := "jwk-queue-legacy-" + uuid.NewString()
	const encryptionKey = "jwk-queue-es256-encryption-key"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values($1,'anon','postgres://unused','jwt','service'),
      ($2,'anon','postgres://unused','jwt','service')`, tenantID, legacyTenantID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(cleanupCtx, "delete from pgboss_v10.job where data->>'tenantId'=$1", tenantID); err != nil {
				return err
			}
			_, err := tx.Exec(cleanupCtx, "delete from public.tenants where id=any($1::text[])", []string{tenantID, legacyTenantID})
			return err
		})
	})

	q := New(db, config.Config{
		PGQueueEnabled:    true,
		EncryptionKey:     encryptionKey,
		URLSigningJWKType: "ES256",
	})
	if err := q.EnqueueJWKCreate(t.Context(), tenantID); err != nil {
		t.Fatal(err)
	}
	createPayload := assertQueuedJWKType(t, db, tenantID, JWKCreateQueueName, "ES256")
	if err := q.handle(t.Context(), Job{Name: JWKCreateQueueName, Data: createPayload}); err != nil {
		t.Fatalf("handle JWK create: %v", err)
	}
	first, ok, err := jwks.URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || first.Algorithm != "ES256" || first.JWK == nil {
		t.Fatalf("created JWK = %#v, ok %v, err %v", first, ok, err)
	}

	if err := q.EnqueueJWKRoll(t.Context(), tenantID); err != nil {
		t.Fatal(err)
	}
	rollPayload := assertQueuedJWKType(t, db, tenantID, JWKRollQueueName, "ES256")
	if err := q.handle(t.Context(), Job{Name: JWKRollQueueName, Data: rollPayload}); err != nil {
		t.Fatalf("handle JWK roll: %v", err)
	}
	second, ok, err := jwks.URLSigningKey(t.Context(), db, tenantID, encryptionKey)
	if err != nil || !ok || second.Algorithm != "ES256" || second.KID == first.KID {
		t.Fatalf("rolled JWK = %#v, ok %v, err %v; first kid %q", second, ok, err, first.KID)
	}

	legacyPayload := []byte(`{"tenant":{"ref":"` + legacyTenantID + `"}}`)
	if err := q.handle(t.Context(), Job{Name: JWKCreateQueueName, Data: legacyPayload}); err != nil {
		t.Fatalf("handle legacy JWK create: %v", err)
	}
	legacyKey, ok, err := jwks.URLSigningKey(t.Context(), db, legacyTenantID, encryptionKey)
	if err != nil || !ok || legacyKey.Algorithm != "ES256" {
		t.Fatalf("legacy queue payload config fallback key = %#v, ok %v, err %v", legacyKey, ok, err)
	}
}

func assertQueuedJWKType(t *testing.T, db *database.Pool, tenantID, name, want string) []byte {
	t.Helper()
	var raw []byte
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select data from pgboss_v10.job
where name=$1 and data->>'tenantId'=$2
order by created_on desc limit 1`, name, tenantID).Scan(&raw)
	}); err != nil {
		t.Fatal(err)
	}
	var payload jwksJob
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.KeyType != want || payload.TenantID != tenantID || payload.Tenant.Ref != tenantID {
		t.Fatalf("queued %s payload = %#v", name, payload)
	}
	return raw
}
