package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"testing"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

func TestSingleTenantURLSigningJWKIsUsedForMintAndFullSetVerification(t *testing.T) {
	urlKey := auth.JWK{
		Kty: "oct", Kid: "storage-url-signing-key_static", Alg: "HS512", Use: "sig",
		K: base64.RawURLEncoding.EncodeToString([]byte("a sufficiently long static URL signing secret")),
	}
	secondary := auth.JWK{
		Kty: "oct", Kid: "secondary", Alg: "HS512", Use: "sig",
		K: base64.RawURLEncoding.EncodeToString([]byte("a second active tenant signing secret")),
	}
	raw, err := json.Marshal(struct {
		Keys          []auth.JWK `json:"keys"`
		URLSigningKey auth.JWK   `json:"urlSigningKey"`
	}{Keys: []auth.JWK{secondary}, URLSigningKey: urlKey})
	if err != nil {
		t.Fatal(err)
	}
	server := &Server{config: config.Config{JWTSecret: "legacy", JWTAlgorithm: "HS256", TenantJWKS: raw}}

	selected, err := server.objectSigningKey(context.Background())
	if err != nil || selected.KID != urlKey.Kid || selected.Algorithm != "HS512" {
		t.Fatalf("selected key = %#v, %v", selected, err)
	}
	token, err := auth.MintObjectTokenWithKey(selected, "bucket/from-url-key", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.verifyObjectTokenClaims(context.Background(), token, "bucket/from-url-key", "download"); err != nil {
		t.Fatalf("verify selected urlSigningKey: %v", err)
	}

	secondaryKey, err := auth.ObjectSigningKeyFromJWK(secondary)
	if err != nil {
		t.Fatal(err)
	}
	secondaryToken, err := auth.MintObjectTokenWithKey(secondaryKey, "bucket/from-secondary", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.verifyObjectTokenClaims(context.Background(), secondaryToken, "bucket/from-secondary", "download"); err != nil {
		t.Fatalf("verify secondary active key: %v", err)
	}
}

func TestLegacyObjectSigningUsesConfiguredHMACAlgorithm(t *testing.T) {
	server := &Server{config: config.Config{JWTSecret: "legacy", JWTAlgorithm: "HS512"}}
	key, err := server.objectSigningKey(context.Background())
	if err != nil || key.Algorithm != "HS512" {
		t.Fatalf("legacy key = %#v, %v", key, err)
	}
	token, err := auth.MintObjectTokenWithKey(key, "bucket/legacy", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.verifyObjectTokenClaims(context.Background(), token, "bucket/legacy", "download"); err != nil {
		t.Fatal(err)
	}
}
