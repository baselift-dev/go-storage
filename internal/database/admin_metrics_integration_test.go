package database

import (
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestBootstrapMigratesHTTPMetricRegistryIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	assertHTTPMetricRegistry(t, db, true)

	// Recreate the one-row registry emitted by the previous Go bootstrap and
	// advertise a non-current marker. Bootstrap must preserve its disabled value
	// while splitting it into the two independently controlled families.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `delete from storage.admin_metrics_config
where name in ('storage_http_requests_total','storage_http_request_duration_seconds')`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `insert into storage.admin_metrics_config(name,enabled)
values('http_requests',false) on conflict(name) do update set enabled=excluded.enabled`); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `update storage.admin_tenant_migrations
	set version='go-storage-bootstrap-v10',status='COMPLETED' where tenant_id='default';
	insert into storage.go_storage_migration_history(
	  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
	) values('go-storage','sha256:metrics-v10-source','go-storage-bootstrap-v9','go-storage-bootstrap-v10','COMPLETED',now(),now())`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertHTTPMetricRegistry(t, db, false)
}

func assertHTTPMetricRegistry(t *testing.T, db *Pool, wantEnabled bool) {
	t.Helper()
	var current, matching, legacy int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
count(*) filter (where name in ('storage_http_requests_total','storage_http_request_duration_seconds')),
count(*) filter (where name in ('storage_http_requests_total','storage_http_request_duration_seconds') and enabled=$1),
count(*) filter (where name='http_requests')
from storage.admin_metrics_config`, wantEnabled).Scan(&current, &matching, &legacy)
	}); err != nil {
		t.Fatal(err)
	}
	if current != 2 || matching != 2 || legacy != 0 {
		t.Fatalf("HTTP metric registry rows = current:%d matching:%d legacy:%d, want 2/2/0 enabled=%v", current, matching, legacy, wantEnabled)
	}
}
