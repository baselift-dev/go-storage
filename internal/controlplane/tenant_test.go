package controlplane

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestTenantBootstrapPolicyAllowsOnlyAuditedSupportedGoUpgrade(t *testing.T) {
	approved := config.Config{
		DBMigrationBackupReference:       "fleet-pitr-20260907",
		DBMigrationAcknowledgeNoRollback: true,
	}
	v10 := database.MigrationSource{
		Kind: database.MigrationSourceGo, Fingerprint: "sha256:go-storage-bootstrap-v10",
		GoVersion: "go-storage-bootstrap-v10", GoStatus: "COMPLETED", GoOwnershipProven: true,
	}
	policy, err := tenantBootstrapPolicy(v10, approved)
	if err != nil {
		t.Fatalf("v10 policy: %v", err)
	}
	if !policy.RequireExactSource || policy.ExpectedSourceFingerprint != v10.Fingerprint || policy.BackupReference == "" || !policy.AcknowledgeNoBinaryRollback {
		t.Fatalf("v10 tenant policy = %+v", policy)
	}

	for name, source := range map[string]database.MigrationSource{
		"native":     {Kind: database.MigrationSourceNative, Fingerprint: "sha256:native"},
		"unknown":    {Kind: database.MigrationSourceUnknown, Fingerprint: "sha256:unknown"},
		"look-alike": {Kind: database.MigrationSourceGo, Fingerprint: "sha256:fake", GoVersion: "go-storage-bootstrap-v7", GoStatus: "COMPLETED"},
		"old-v6":     {Kind: database.MigrationSourceGo, Fingerprint: "sha256:v6", GoVersion: "go-storage-bootstrap-v6", GoStatus: "COMPLETED", GoOwnershipProven: true},
		"old-v7":     {Kind: database.MigrationSourceGo, Fingerprint: "sha256:v7", GoVersion: "go-storage-bootstrap-v7", GoStatus: "COMPLETED", GoOwnershipProven: true},
		"old-v8":     {Kind: database.MigrationSourceGo, Fingerprint: "sha256:v8", GoVersion: "go-storage-bootstrap-v8", GoStatus: "COMPLETED", GoOwnershipProven: true},
		"old-v9":     {Kind: database.MigrationSourceGo, Fingerprint: "sha256:v9", GoVersion: "go-storage-bootstrap-v9", GoStatus: "COMPLETED", GoOwnershipProven: true},
	} {
		if _, err := tenantBootstrapPolicy(source, approved); !errors.Is(err, database.ErrUnsafeMigrationSource) {
			t.Errorf("%s source error = %v", name, err)
		}
	}
	if _, err := tenantBootstrapPolicy(v10, config.Config{}); !errors.Is(err, database.ErrUnsafeMigrationSource) {
		t.Fatalf("v10 without recovery approval = %v", err)
	}

	current := v10
	current.GoVersion = database.CurrentBootstrapVersion
	current.Fingerprint = "sha256:current"
	if policy, err := tenantBootstrapPolicy(current, config.Config{}); err != nil || policy.RequireExactSource {
		t.Fatalf("current tenant policy = %+v, %v", policy, err)
	}
}

func TestNativeJWKIdentifiersAndPublicValidation(t *testing.T) {
	id := uuid.New()
	kid := PublicJWKID("issuer_with_underscore", id.String())
	parsed, err := JWKUUID(kid)
	if err != nil || parsed != id {
		t.Fatalf("JWKUUID(%q) = %v, %v", kid, parsed, err)
	}
	for _, key := range []map[string]any{
		{"kty": "oct", "k": "c2VjcmV0"},
		{"kty": "RSA", "n": "AQ", "e": "AQAB"},
		{"kty": "EC", "crv": "P-256", "x": "AQ", "y": "Ag"},
		{"kty": "OKP", "crv": "Ed25519", "x": "AQ"},
	} {
		if err := ValidatePublicJWK(key); err != nil {
			t.Fatalf("valid public JWK %#v rejected: %v", key, err)
		}
	}
	for _, key := range []map[string]any{
		{"kty": "RSA", "n": "AQ", "e": "AQAB", "d": "private"},
		{"kty": "EC", "crv": "P-256", "x": "AQ", "y": "Ag", "d": "private"},
		{"kty": "OKP", "crv": "Ed25519", "x": "AQ", "d": "private"},
	} {
		if err := ValidatePublicJWK(key); err == nil {
			t.Fatalf("private JWK %#v accepted", key)
		}
	}
}
