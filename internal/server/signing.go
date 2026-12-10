package server

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
)

type tenantSigningJWKS struct {
	Keys          []auth.JWK `json:"keys"`
	URLSigningKey *auth.JWK  `json:"urlSigningKey"`
}

// objectSigningSecret resolves an active tenant URL-signing JWK before falling
// back to the legacy tenant JWT secret. It is deliberately read on demand so a
// successful roll affects newly issued URLs immediately across API instances.
func (s *Server) objectSigningKey(ctx context.Context) (auth.ObjectSigningKey, error) {
	if !s.config.MultiTenant || s.control == nil {
		configured, err := parseTenantSigningJWKS(s.config.TenantJWKS)
		if err != nil {
			return auth.ObjectSigningKey{}, err
		}
		if configured.URLSigningKey != nil {
			return auth.ObjectSigningKeyFromJWK(*configured.URLSigningKey)
		}
		return s.legacyObjectSigningKey(), nil
	}
	tenantID := s.config.TenantID
	if tenantID == "" {
		tenantID = "default"
	}
	key, ok, err := jwks.URLSigningKey(ctx, s.control.Database(), tenantID, s.config.EncryptionKey)
	if err != nil {
		return auth.ObjectSigningKey{}, err
	}
	if ok {
		return key, nil
	}
	return s.legacyObjectSigningKey(), nil
}

func (s *Server) legacyObjectSigningKey() auth.ObjectSigningKey {
	algorithm := strings.ToUpper(strings.TrimSpace(s.config.JWTAlgorithm))
	if algorithm != "HS256" && algorithm != "HS384" && algorithm != "HS512" {
		algorithm = "HS256"
	}
	return auth.ObjectSigningKey{Secret: s.config.JWTSecret, Algorithm: algorithm}
}

// verifyObjectTokenClaims verifies against the complete active tenant keyset,
// matching native Storage. The legacy secret stays available for unkeyed URLs
// during a JWK migration. Single-tenant JWT_JWKS.urlSigningKey is appended to
// keys when necessary so a valid signing configuration cannot mint tokens that
// the same process is unable to consume.
func (s *Server) verifyObjectTokenClaims(ctx context.Context, token, path, scope string) (auth.ObjectTokenClaims, error) {
	_ = ctx // kept in the contract because multitenant key resolution is request-scoped
	configured, err := parseTenantSigningJWKS(s.config.TenantJWKS)
	if err != nil {
		return auth.ObjectTokenClaims{}, err
	}
	if configured.URLSigningKey != nil && !containsSigningJWK(configured.Keys, *configured.URLSigningKey) {
		configured.Keys = append(configured.Keys, *configured.URLSigningKey)
	}
	encoded, err := json.Marshal(struct {
		Keys []auth.JWK `json:"keys"`
	}{Keys: configured.Keys})
	if err != nil {
		return auth.ObjectTokenClaims{}, err
	}
	algorithm := strings.ToUpper(strings.TrimSpace(s.config.JWTAlgorithm))
	if algorithm == "" {
		algorithm = "HS256"
	}
	return auth.VerifyObjectTokenClaimsWithJWKS(token, s.config.JWTSecret, algorithm, encoded, path, scope)
}

func parseTenantSigningJWKS(raw []byte) (tenantSigningJWKS, error) {
	if len(strings.TrimSpace(string(raw))) == 0 {
		return tenantSigningJWKS{Keys: []auth.JWK{}}, nil
	}
	var configured tenantSigningJWKS
	if err := json.Unmarshal(raw, &configured); err != nil || configured.Keys == nil {
		return tenantSigningJWKS{}, fmt.Errorf("invalid tenant JWT JWKS")
	}
	return configured, nil
}

func containsSigningJWK(keys []auth.JWK, candidate auth.JWK) bool {
	for _, key := range keys {
		if candidate.Kid != "" && key.Kid == candidate.Kid {
			return true
		}
		if candidate.Kid == "" && key.Kid == "" && key.Kty == candidate.Kty && key.Alg == candidate.Alg && key.K == candidate.K && key.X == candidate.X && key.Y == candidate.Y {
			return true
		}
	}
	return false
}
