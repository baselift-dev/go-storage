// Package jwks manages encrypted native public.tenants_jwks records.
package jwks

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

const (
	URLSigningKind           = controlplane.URLSigningKind
	URLSigningJWKTypeHS512   = "HS512"
	URLSigningJWKTypeES256   = "ES256"
	DefaultURLSigningJWKType = URLSigningJWKTypeHS512
)

// EnsureURLSigningKey preserves the original HS512 API for callers that do not
// yet carry the native URL-signing key type setting.
func EnsureURLSigningKey(ctx context.Context, db *database.Pool, tenantID, encryptionKey string) (string, bool, error) {
	return EnsureURLSigningKeyWithType(ctx, db, tenantID, encryptionKey, DefaultURLSigningJWKType)
}

// EnsureURLSigningKeyWithType creates the tenant's active URL-signing key only
// when absent. Existing active keys are retained even when keyType differs,
// matching the native idempotent generator contract.
func EnsureURLSigningKeyWithType(ctx context.Context, db *database.Pool, tenantID, encryptionKey, keyType string) (string, bool, error) {
	if tenantID == "" {
		return "", false, fmt.Errorf("tenant id is required")
	}
	keyType, err := NormalizeURLSigningJWKType(keyType)
	if err != nil {
		return "", false, err
	}
	var kid string
	var created bool
	err = db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		kid, created, err = EnsureURLSigningKeyTxWithType(ctx, tx, tenantID, encryptionKey, keyType)
		return err
	})
	return kid, created, err
}

// EnsureURLSigningKeyTx preserves the original HS512 transaction API.
func EnsureURLSigningKeyTx(ctx context.Context, tx pgx.Tx, tenantID, encryptionKey string) (string, bool, error) {
	return EnsureURLSigningKeyTxWithType(ctx, tx, tenantID, encryptionKey, DefaultURLSigningJWKType)
}

// EnsureURLSigningKeyTxWithType is used by Admin tenant creation so the native
// tenant and its first selected-type signing key commit atomically.
func EnsureURLSigningKeyTxWithType(ctx context.Context, tx pgx.Tx, tenantID, encryptionKey, keyType string) (string, bool, error) {
	keyType, err := NormalizeURLSigningJWKType(keyType)
	if err != nil {
		return "", false, err
	}
	kid, err := activeKID(ctx, tx, tenantID)
	if err == nil {
		return kid, false, nil
	}
	if err != pgx.ErrNoRows {
		return "", false, err
	}
	kid, err = insertURLSigningKey(ctx, tx, tenantID, encryptionKey, keyType, true)
	if err == pgx.ErrNoRows {
		kid, err = activeKID(ctx, tx, tenantID)
		return kid, false, err
	}
	return kid, err == nil, err
}

// RollURLSigningKey preserves the original HS512 API.
func RollURLSigningKey(ctx context.Context, db *database.Pool, tenantID, encryptionKey string) (oldKID, newKID string, err error) {
	return RollURLSigningKeyWithType(ctx, db, tenantID, encryptionKey, DefaultURLSigningJWKType)
}

// RollURLSigningKeyWithType atomically retires the active key and creates a
// replacement of keyType.
func RollURLSigningKeyWithType(ctx context.Context, db *database.Pool, tenantID, encryptionKey, keyType string) (oldKID, newKID string, err error) {
	if tenantID == "" {
		return "", "", fmt.Errorf("tenant id is required")
	}
	keyType, err = NormalizeURLSigningJWKType(keyType)
	if err != nil {
		return "", "", err
	}
	err = db.Super(ctx, func(tx pgx.Tx) error {
		oldKID, err = activeKID(ctx, tx, tenantID)
		if err != nil && err != pgx.ErrNoRows {
			return err
		}
		if oldKID != "" {
			id, parseErr := controlplane.JWKUUID(oldKID)
			if parseErr != nil {
				return parseErr
			}
			if _, err := tx.Exec(ctx, "update public.tenants_jwks set active=false where tenant_id=$1 and id=$2", tenantID, id); err != nil {
				return err
			}
		}
		newKID, err = insertURLSigningKey(ctx, tx, tenantID, encryptionKey, keyType, false)
		return err
	})
	return oldKID, newKID, err
}

// URLSigningKey returns the decrypted active HS512 or ES256 URL-signing key.
func URLSigningKey(ctx context.Context, db *database.Pool, tenantID, encryptionKey string) (auth.ObjectSigningKey, bool, error) {
	if tenantID == "" {
		return auth.ObjectSigningKey{}, false, nil
	}
	var id, encrypted string
	err := db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
select id::text,content
from public.tenants_jwks
where tenant_id=$1 and kind=$2 and active=true
order by created_at desc,id
limit 1`, tenantID, URLSigningKind).Scan(&id, &encrypted)
	})
	if err == pgx.ErrNoRows {
		return auth.ObjectSigningKey{}, false, nil
	}
	if err != nil {
		return auth.ObjectSigningKey{}, false, err
	}
	plaintext, err := auth.DecryptOpenSSL(encrypted, encryptionKey)
	if err != nil {
		return auth.ObjectSigningKey{}, false, fmt.Errorf("decrypt active URL signing JWK: %w", err)
	}
	var key auth.JWK
	if err := json.Unmarshal([]byte(plaintext), &key); err != nil {
		return auth.ObjectSigningKey{}, false, fmt.Errorf("decode active URL signing JWK: %w", err)
	}
	if key.Kty == "oct" && key.Alg == "" {
		key.Alg = "HS512"
	}
	if !((key.Kty == "oct" && key.Alg == URLSigningJWKTypeHS512) ||
		(key.Kty == "EC" && key.Alg == URLSigningJWKTypeES256 && key.D != "")) {
		return auth.ObjectSigningKey{}, false, fmt.Errorf("invalid active URL signing JWK")
	}
	key.Kid = controlplane.PublicJWKID(URLSigningKind, id)
	resolved, err := auth.ObjectSigningKeyFromJWK(key)
	if err != nil {
		return auth.ObjectSigningKey{}, false, fmt.Errorf("invalid active URL signing JWK: %w", err)
	}
	return resolved, true, nil
}

// Add stores a validated JWK in the native encrypted content column.
func Add(ctx context.Context, db *database.Pool, tenantID, kind, encryptionKey string, key map[string]any) (string, error) {
	if tenantID == "" || strings.TrimSpace(kind) == "" || len(kind) > 50 {
		return "", fmt.Errorf("invalid tenant or JWK kind")
	}
	if err := controlplane.ValidatePublicJWK(key); err != nil {
		return "", err
	}
	delete(key, "kid")
	plaintext, err := json.Marshal(key)
	if err != nil {
		return "", err
	}
	encrypted, err := auth.EncryptOpenSSL(string(plaintext), encryptionKey)
	if err != nil {
		return "", err
	}
	var id string
	err = db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
insert into public.tenants_jwks(tenant_id,kind,content,active)
values($1,$2,$3,false)
returning id::text`, tenantID, kind, encrypted).Scan(&id)
	})
	if err != nil {
		return "", err
	}
	return controlplane.PublicJWKID(kind, id), nil
}

// Toggle updates a native UUID-backed JWK selected through its public kid.
func Toggle(ctx context.Context, db *database.Pool, tenantID, kid string, active bool) error {
	id, err := controlplane.JWKUUID(kid)
	if err != nil {
		return err
	}
	return db.Super(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "update public.tenants_jwks set active=$3 where tenant_id=$1 and id=$2", tenantID, id, active)
		if err == nil && tag.RowsAffected() == 0 {
			return pgx.ErrNoRows
		}
		return err
	})
}

func activeKID(ctx context.Context, tx pgx.Tx, tenantID string) (string, error) {
	var id string
	err := tx.QueryRow(ctx, `
select id::text from public.tenants_jwks
where tenant_id=$1 and kind=$2 and active=true
order by created_at desc,id
limit 1`, tenantID, URLSigningKind).Scan(&id)
	if err != nil {
		return "", err
	}
	return controlplane.PublicJWKID(URLSigningKind, id), nil
}

func insertURLSigningKey(ctx context.Context, tx pgx.Tx, tenantID, encryptionKey, keyType string, idempotent bool) (string, error) {
	key, err := generateURLSigningJWK(keyType)
	if err != nil {
		return "", err
	}
	plaintext, err := json.Marshal(key)
	if err != nil {
		return "", err
	}
	encrypted, err := auth.EncryptOpenSSL(string(plaintext), encryptionKey)
	if err != nil {
		return "", err
	}
	query := `
insert into public.tenants_jwks(tenant_id,kind,content,active)
values($1,$2,$3,true)
returning id::text`
	if idempotent {
		query = `
insert into public.tenants_jwks(tenant_id,kind,content,active)
values($1,$2,$3,true)
on conflict do nothing
returning id::text`
	}
	var id string
	if err := tx.QueryRow(ctx, query, tenantID, URLSigningKind, encrypted).Scan(&id); err != nil {
		return "", err
	}
	return controlplane.PublicJWKID(URLSigningKind, id), nil
}

// NormalizeURLSigningJWKType validates the two URL-signing key types exposed
// by native Storage 1.73. Empty input retains the historical HS512 default.
func NormalizeURLSigningJWKType(keyType string) (string, error) {
	keyType = strings.ToUpper(strings.TrimSpace(keyType))
	if keyType == "" {
		return DefaultURLSigningJWKType, nil
	}
	if keyType != URLSigningJWKTypeHS512 && keyType != URLSigningJWKTypeES256 {
		return "", fmt.Errorf("URL signing JWK type must be HS512 or ES256, got %q", keyType)
	}
	return keyType, nil
}

func generateURLSigningJWK(keyType string) (auth.JWK, error) {
	keyType, err := NormalizeURLSigningJWKType(keyType)
	if err != nil {
		return auth.JWK{}, err
	}
	if keyType == URLSigningJWKTypeES256 {
		return auth.GenerateES256ObjectSigningJWK()
	}
	secret := make([]byte, 64)
	if _, err := rand.Read(secret); err != nil {
		return auth.JWK{}, fmt.Errorf("generate URL signing key: %w", err)
	}
	return auth.JWK{
		Kty: "oct",
		K:   base64.RawURLEncoding.EncodeToString(secret),
		Alg: URLSigningJWKTypeHS512,
		Use: "sig",
	}, nil
}
