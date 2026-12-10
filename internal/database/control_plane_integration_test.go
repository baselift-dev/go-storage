package database

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
)

func TestTenantMigrationGenerationFenceIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	const tenantID = "tenant-generation-fence"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.tenants(
  id,anon_key,database_url,jwt_secret,service_key,
  migrations_version,migrations_status,migrations_target_version
) values($1,'anon','database','jwt','service','go-storage-bootstrap-v10','COMPLETED','go-storage-bootstrap-v99')`, tenantID)
		return err
	}); err != nil {
		t.Fatalf("insert legacy tenant: %v", err)
	}

	assertState := func(wantVersion, wantStatus string) {
		t.Helper()
		var version, status, target, anonKey string
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select
coalesce(migrations_version,''),coalesce(migrations_status,''),migrations_target_version,anon_key
from public.tenants where id=$1`, tenantID).Scan(&version, &status, &target, &anonKey)
		}); err != nil {
			t.Fatal(err)
		}
		if version != wantVersion || status != wantStatus || target != CurrentBootstrapVersion {
			t.Fatalf("tenant migration state = (%q,%q,%q), want (%q,%q,%q)",
				version, status, target, wantVersion, wantStatus, CurrentBootstrapVersion)
		}
		if anonKey != "ordinary-update" {
			t.Fatalf("ordinary tenant update was not preserved: anon_key=%q", anonKey)
		}
	}

	// A legacy insert cannot pre-seed a future target, and an unrelated update
	// remains valid without a migration-writer GUC.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `update public.tenants set anon_key='ordinary-update' where id=$1`, tenantID)
		return err
	}); err != nil {
		t.Fatalf("ordinary tenant update: %v", err)
	}
	assertState("go-storage-bootstrap-v10", "COMPLETED")

	write := func(writer, reset, version, status, target string) error {
		return db.Super(t.Context(), func(tx pgx.Tx) error {
			if writer != "" {
				if _, err := tx.Exec(t.Context(), `select
set_config('go_storage.tenant_migration_generation',$1,true),
set_config('go_storage.tenant_migration_reset',$2,true)`, writer, reset); err != nil {
					return err
				}
			}
			_, err := tx.Exec(t.Context(), `update public.tenants
set migrations_version=$2,migrations_status=$3,migrations_target_version=$4
where id=$1`, tenantID, version, status, target)
			return err
		})
	}
	for name, writer := range map[string]string{
		"missing writer generation":  "",
		"previous writer generation": "go-storage-bootstrap-v10",
		"future writer generation":   "go-storage-bootstrap-v12",
	} {
		t.Run(name, func(t *testing.T) {
			if err := write(writer, "", "go-storage-bootstrap-v10", "FAILED", CurrentBootstrapVersion); err == nil || !strings.Contains(err.Error(), "writer generation") {
				t.Fatalf("stale migration write = %v, want generation rejection", err)
			}
			assertState("go-storage-bootstrap-v10", "COMPLETED")
		})
	}

	if err := write(CurrentBootstrapVersion, "", "go-storage-bootstrap-v10", "FAILED", CurrentBootstrapVersion); err != nil {
		t.Fatalf("record current generation failure: %v", err)
	}
	assertState("go-storage-bootstrap-v10", "FAILED")
	if err := write(CurrentBootstrapVersion, "", CurrentBootstrapVersion, "COMPLETED", CurrentBootstrapVersion); err != nil {
		t.Fatalf("complete current generation: %v", err)
	}
	assertState(CurrentBootstrapVersion, "COMPLETED")

	if err := write(CurrentBootstrapVersion, "", CurrentBootstrapVersion, "FAILED", CurrentBootstrapVersion); err == nil || !strings.Contains(err.Error(), "terminal") {
		t.Fatalf("uncontrolled terminal regression = %v, want rejection", err)
	}
	assertState(CurrentBootstrapVersion, "COMPLETED")
	if err := write(CurrentBootstrapVersion, CurrentBootstrapVersion, CurrentBootstrapVersion, "PENDING", CurrentBootstrapVersion); err != nil {
		t.Fatalf("explicit same-generation reset: %v", err)
	}
	assertState(CurrentBootstrapVersion, "PENDING")
	if err := write(CurrentBootstrapVersion, "", CurrentBootstrapVersion, "COMPLETED", CurrentBootstrapVersion); err != nil {
		t.Fatalf("complete reset attempt: %v", err)
	}
	assertState(CurrentBootstrapVersion, "COMPLETED")

	if err := write(CurrentBootstrapVersion, "", CurrentBootstrapVersion, "COMPLETED", "go-storage-bootstrap-v12"); err == nil || !strings.Contains(err.Error(), "database managed") {
		t.Fatalf("direct target change = %v, want rejection", err)
	}
	assertState(CurrentBootstrapVersion, "COMPLETED")
	if err := db.RequireCurrentBootstrap(t.Context()); err != nil {
		t.Fatalf("RequireCurrentBootstrap with intact generation fence: %v", err)
	}
}

func TestTenantMigrationGenerationFenceInvariantsIntegration(t *testing.T) {
	for _, test := range []struct {
		name  string
		drift string
		want  string
	}{
		{
			name: "function body",
			drift: `create or replace function public.tenants_migration_generation_fence_trigger()
returns trigger language plpgsql as $$ begin return new; end $$`,
			want: "routine public.tenants_migration_generation_fence_trigger()",
		},
		{
			name:  "trigger",
			drift: `drop trigger tenants_migration_generation_fence_trigger on public.tenants`,
			want:  "trigger public.tenants.tenants_migration_generation_fence_trigger",
		},
		{
			name: "row target",
			drift: `insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values('generation-drift','anon','database','jwt','service');
alter table public.tenants disable trigger tenants_migration_generation_fence_trigger;
update public.tenants set migrations_target_version='go-storage-bootstrap-v12' where id='generation-drift';
alter table public.tenants enable trigger tenants_migration_generation_fence_trigger`,
			want: "tenant migration generation targets",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.pool.Exec(t.Context(), test.drift); err != nil {
				t.Fatal(err)
			}
			if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("RequireCurrentBootstrap after %s drift = %v, want %q", test.name, err, test.want)
			}
		})
	}
}

// This test is opt-in because it migrates GO_STORAGE_TEST_DATABASE_URL. Use a
// disposable database, never a shared development database.
func TestLegacyControlPlaneMigrationIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	const encryptionKey = "legacy-control-integration-key"
	tenantID := "legacy-" + uuid.NewString()
	conflictID := "conflict-" + uuid.NewString()
	credentialID := uuid.New()
	accessKey := "legacy-access-" + credentialID.String()
	jwkUUID := uuid.New()
	encrypt := func(value string) string {
		encoded, encryptErr := auth.EncryptOpenSSL(value, encryptionKey)
		if encryptErr != nil {
			t.Fatal(encryptErr)
		}
		return encoded
	}
	legacyConfig, _ := json.Marshal(map[string]any{
		"anonKey": "legacy-anon", "databaseUrl": databaseURL,
		"databasePoolUrl": databaseURL + "&application_name=legacy_pool",
		"jwtSecret":       "legacy-jwt", "serviceKey": "legacy-service",
		"jwks": map[string]any{"keys": []any{}},
	})
	jwkContent, _ := json.Marshal(map[string]any{"kty": "oct", "k": "c2VjcmV0", "alg": "HS512"})
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		// Existing native rows, including Bootstrap's synthetic legacy default,
		// must be skipped before legacy plaintext validation.
		for _, id := range []string{"default", conflictID} {
			if _, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values($1,$2,$3,$4,$5) on conflict(id) do nothing`, id,
				encrypt("native-anon"), encrypt(databaseURL), encrypt("native-jwt"), encrypt("native-service")); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.admin_tenants(id,file_size_limit,config)
values($1,12345,$2::jsonb),($3,null,'{}'::jsonb)`, tenantID, string(legacyConfig), conflictID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.admin_tenant_migrations(tenant_id,version,status)
values($1,'legacy-version','COMPLETED')`, tenantID); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.admin_s3_credentials(id,tenant_id,access_key,secret_key,description,claims)
values($1,$2,$3,'legacy-s3-secret','legacy description','{"role":"authenticated"}')`, credentialID, tenantID, accessKey); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.admin_jwks(kid,tenant_id,kind,jwk,active)
values($1,$2,'issuer', $3::jsonb,true)`, "issuer_"+jwkUUID.String(), tenantID, string(jwkContent))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(t.Context(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(t.Context(), "delete from storage.admin_tenants where id=any($1::text[])", []string{tenantID, conflictID})
			_, err := tx.Exec(t.Context(), "delete from public.tenants where id=any($1::text[])", []string{tenantID, conflictID})
			return err
		})
	})

	defaults := LegacyControlPlaneDefaults{EncryptionKey: encryptionKey}
	if err := db.MigrateLegacyControlPlane(t.Context(), defaults); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateLegacyControlPlane(t.Context(), defaults); err != nil {
		t.Fatalf("idempotent migration failed: %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var anon, directURL, poolURL, secret, content, conflictAnon string
		var tenantCount, credentialCount, jwkCount, legacyCount int
		if err := tx.QueryRow(t.Context(), `
select anon_key,database_url,database_pool_url from public.tenants where id=$1`, tenantID).
			Scan(&anon, &directURL, &poolURL); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), "select secret_key from public.tenants_s3_credentials where id=$1", credentialID).Scan(&secret); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), "select content from public.tenants_jwks where id=$1", jwkUUID).Scan(&content); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), "select anon_key from public.tenants where id=$1", conflictID).Scan(&conflictAnon); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `
select
 (select count(*) from public.tenants where id=$1),
 (select count(*) from public.tenants_s3_credentials where id=$2),
 (select count(*) from public.tenants_jwks where id=$3),
 (select count(*) from storage.admin_tenants where id=$1)`, tenantID, credentialID, jwkUUID).
			Scan(&tenantCount, &credentialCount, &jwkCount, &legacyCount); err != nil {
			return err
		}
		for name, pair := range map[string][2]string{
			"anon": {anon, "legacy-anon"}, "database": {directURL, databaseURL},
			"pool":     {poolURL, databaseURL + "&application_name=legacy_pool"},
			"S3":       {secret, "legacy-s3-secret"},
			"conflict": {conflictAnon, "native-anon"},
		} {
			got, err := auth.DecryptOpenSSL(pair[0], encryptionKey)
			if err != nil || got != pair[1] {
				t.Fatalf("%s native value = %q, %v; want %q", name, got, err, pair[1])
			}
		}
		decryptedJWK, err := auth.DecryptOpenSSL(content, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		var gotJWK, wantJWK map[string]any
		if json.Unmarshal([]byte(decryptedJWK), &gotJWK) != nil || json.Unmarshal(jwkContent, &wantJWK) != nil || !reflect.DeepEqual(gotJWK, wantJWK) {
			t.Fatalf("JWK native value = %s, want %s", decryptedJWK, jwkContent)
		}
		if tenantCount != 1 || credentialCount != 1 || jwkCount != 1 || legacyCount != 1 {
			t.Fatalf("migration counts = tenant:%d credential:%d jwk:%d legacy:%d", tenantCount, credentialCount, jwkCount, legacyCount)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestFreshMultitenantControlPlaneSkipsSyntheticDefaultIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.MigrateLegacyControlPlane(t.Context(), LegacyControlPlaneDefaults{
		EncryptionKey: "fresh-multitenant-control-plane-key",
	}); err != nil {
		t.Fatalf("migrate fresh legacy control plane: %v", err)
	}
	var nativeDefault int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select count(*)::int from public.tenants where id='default'").Scan(&nativeDefault)
	}); err != nil {
		t.Fatal(err)
	}
	if nativeDefault != 0 {
		t.Fatalf("synthetic default was exposed as native tenant: %d", nativeDefault)
	}
}
