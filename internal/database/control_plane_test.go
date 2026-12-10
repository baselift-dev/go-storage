package database

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestNativeControlPlaneSchemaKeepsCompatibilityContract(t *testing.T) {
	required := []string{
		"create table if not exists public.tenants (",
		"anon_key text not null",
		"database_url text not null",
		"jwt_secret text not null",
		"service_key text not null",
		"create index if not exists tenants_migration_version_idx",
		"check (delete_objects_limit is null or delete_objects_limit > 0)",
		"pg_notify('tenants_update', '\"' || new.id || '\"')",
		"create table if not exists public.tenants_s3_credentials (",
		"tenant_id text references public.tenants(id) on delete cascade",
		"create unique index if not exists tenants_s3_credentials_access_key_idx",
		"pg_notify('tenants_s3_credentials_update', '\"' || new.tenant_id || ':' || new.access_key || '\"')",
		"create table if not exists public.tenants_jwks (",
		"create unique index if not exists tenants_jwks_unique_active_signing_key_idx",
		"where active=true and kind='storage-url-signing-key'",
		"pg_notify('tenants_jwks_update', '\"' || new.tenant_id || '\"')",
		"after insert on public.tenants_jwks",
		"after update on public.tenants_jwks",
		"after delete on public.tenants_jwks",
		"revoke all on public.tenants, public.tenants_s3_credentials, public.tenants_jwks",
		"from public, anon, authenticated, service_role",
	}
	for _, fragment := range required {
		if !strings.Contains(nativeControlPlaneSchema, fragment) {
			t.Errorf("native control-plane schema is missing %q", fragment)
		}
	}
}

func TestLegacyJWKIDPreservesNativeUUIDSuffix(t *testing.T) {
	want := uuid.MustParse("caa3c7a5-4310-4d41-9888-346ac442270d")
	for _, kid := range []string{
		"storage-url-signing-key_" + want.String(),
		"kind_with_underscores_" + want.String(),
	} {
		if got := legacyJWKID("tenant-a", kid); got != want {
			t.Fatalf("legacyJWKID(%q) = %s, want %s", kid, got, want)
		}
	}
}

func TestLegacyJWKIDSyntheticFallbackIsStableAndTenantScoped(t *testing.T) {
	first := legacyJWKID("tenant-a", "legacy-key")
	if got := legacyJWKID("tenant-a", "legacy-key"); got != first {
		t.Fatalf("legacyJWKID fallback changed between calls: %s then %s", first, got)
	}
	if got := legacyJWKID("tenant-b", "legacy-key"); got == first {
		t.Fatalf("legacyJWKID fallback is not tenant scoped: both tenants produced %s", got)
	}
	if got := legacyJWKID("tenant-a", "another-key"); got == first {
		t.Fatalf("legacyJWKID fallback is not key scoped: both keys produced %s", got)
	}
}
