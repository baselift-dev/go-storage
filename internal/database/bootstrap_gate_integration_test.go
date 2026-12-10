package database

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestRequireCurrentBootstrapIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)

	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "migration marker table is missing") {
		t.Fatalf("RequireCurrentBootstrap() on empty database = %v, want missing marker table", err)
	}
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() = %v", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err != nil {
		t.Fatalf("RequireCurrentBootstrap() after Bootstrap = %v", err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v2',status='COMPLETED'
where tenant_id='default'`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), `found version "go-storage-bootstrap-v2"`) {
		t.Fatalf("RequireCurrentBootstrap() with old marker = %v, want old version error", err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update storage.admin_tenant_migrations
set version=$1,status='PENDING'
where tenant_id='default'`, CurrentBootstrapVersion)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), `status "PENDING"`) {
		t.Fatalf("RequireCurrentBootstrap() with pending marker = %v, want pending status error", err)
	}
}

func TestBootstrapDoesNotPublishMarkerBeforeOnlineRepairsCompleteIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("initial Bootstrap() = %v", err)
	}
	if _, err := db.pool.Exec(t.Context(), `drop index storage.idx_objects_bucket_id_name`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `create index idx_objects_bucket_id_name on storage.objects(name)`); err != nil {
		t.Fatal(err)
	}

	if err := db.RepairBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "incompatible definition") {
		t.Fatalf("Bootstrap() with incompatible online index = %v, want repair failure", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "completed migration marker is missing") {
		t.Fatalf("RequireCurrentBootstrap() after failed online repair = %v, want missing marker", err)
	}
}

func TestRepairBootstrapRefusesForeignPgBossBeforeMutationIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatalf("initial Bootstrap() = %v", err)
	}
	if _, err := db.pool.Exec(t.Context(), `
drop schema pgboss_v10 cascade;
create schema pgboss_v10;
create table pgboss_v10.version(dummy integer)`); err != nil {
		t.Fatal(err)
	}

	if err := db.RepairBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), `unowned pgboss_v10`) {
		t.Fatalf("RepairBootstrap() with incompatible pg-boss version table = %v, want ownership refusal", err)
	}
	if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), "pgboss_v10") {
		t.Fatalf("RequireCurrentBootstrap() after refused pg-boss takeover = %v, want invariant failure", err)
	}
	var auditStatus string
	if err := db.pool.QueryRow(t.Context(), `select status
from storage.go_storage_migration_history
where target_version=$1
order by updated_at desc limit 1`, CurrentBootstrapVersion).Scan(&auditStatus); err != nil {
		t.Fatal(err)
	}
	if auditStatus != "COMPLETED" {
		t.Fatalf("refused pg-boss takeover mutated audit status to %q", auditStatus)
	}
}

func TestV10UpgradeAdoptsOnlyExactV10PgBossShapeIntegration(t *testing.T) {
	for _, test := range []struct {
		name      string
		driftSQL  string
		wantError string
	}{
		{name: "exact audited v10 shape"},
		{name: "foreign function body", driftSQL: `
create or replace function pgboss_v10.create_queue(queue_name text, options json)
returns void language plpgsql as $function$ begin null; end $function$`, wantError: "incompatible or foreign"},
		{name: "named routine grantee", driftSQL: `grant execute on function pgboss_v10.create_queue(text,json) to anon`, wantError: "routine privileges"},
		{name: "extra routine", driftSQL: `create function pgboss_v10.foreign_queue_helper() returns integer language sql as 'select 1'`, wantError: "routine privileges"},
		{name: "wrong queue marker", driftSQL: `update pgboss_v10.go_storage_queue_identity set version='go-storage-bootstrap-v8' where singleton=true`, wantError: "unsupported"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.pool.Exec(t.Context(), `
select pgboss_v10.create_queue('v10-upgrade-exactly-once','{"policy":"exactly_once"}'::json);
update storage.admin_tenant_migrations
set version='go-storage-bootstrap-v10',status='COMPLETED',updated_at=now()
where tenant_id='default';
insert into storage.go_storage_migration_history(
  source_kind,source_fingerprint,source_version,target_version,status,completed_at,updated_at
) values('go-storage','sha256:test-v10-queue','go-storage-bootstrap-v9','go-storage-bootstrap-v10','COMPLETED',now(),now());
update pgboss_v10.go_storage_queue_identity
set version='go-storage-bootstrap-v10'
where singleton=true`); err != nil {
				t.Fatal(err)
			}
			if test.driftSQL != "" {
				if _, err := db.pool.Exec(t.Context(), test.driftSQL); err != nil {
					t.Fatal(err)
				}
			}
			source, err := db.InspectMigrationSource(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if source.Kind != MigrationSourceGo || source.GoVersion != previousBootstrapVersion || !source.GoOwnershipProven {
				t.Fatalf("v10 source = %+v", source)
			}
			if test.driftSQL == "" {
				v10Shape, shapeErr := db.queueV25ShapeCurrent(t.Context(), false)
				if shapeErr != nil {
					t.Fatal(shapeErr)
				}
				if !v10Shape {
					var routines string
					if err := db.pool.QueryRow(t.Context(), `select string_agg(
  p.oid::regprocedure::text||'='||md5(regexp_replace(btrim(p.prosrc), E'\\s+', ' ', 'g')),
  ',' order by p.oid::regprocedure::text)
from pg_proc p join pg_namespace n on n.oid=p.pronamespace where n.nspname='pgboss_v10'`).Scan(&routines); err != nil {
						t.Fatal(err)
					}
					t.Fatalf("test fixture is not exact v10 shape: routines=%s", routines)
				}
			}
			var beforeFunction string
			if err := db.pool.QueryRow(t.Context(), `select pg_get_functiondef('pgboss_v10.create_queue(text,json)'::regprocedure)`).Scan(&beforeFunction); err != nil {
				t.Fatal(err)
			}
			err = db.Bootstrap(t.Context())
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("Bootstrap() foreign legacy queue = %v, want refusal", err)
				}
				var marker, queueMarker, afterFunction string
				var queueIdentity, runningAttempts int
				if err := db.pool.QueryRow(t.Context(), `select version from storage.admin_tenant_migrations where tenant_id='default'`).Scan(&marker); err != nil {
					t.Fatal(err)
				}
				if err := db.pool.QueryRow(t.Context(), `select version from pgboss_v10.go_storage_queue_identity where singleton=true`).Scan(&queueMarker); err != nil {
					t.Fatal(err)
				}
				if err := db.pool.QueryRow(t.Context(), `select pg_get_functiondef('pgboss_v10.create_queue(text,json)'::regprocedure)`).Scan(&afterFunction); err != nil {
					t.Fatal(err)
				}
				if err := db.pool.QueryRow(t.Context(), `select
  (select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace where n.nspname='pgboss_v10' and c.relname='go_storage_queue_identity'),
  (select count(*) from storage.go_storage_migration_history where target_version=$1 and status='RUNNING')`, CurrentBootstrapVersion).Scan(&queueIdentity, &runningAttempts); err != nil {
					t.Fatal(err)
				}
				if marker != previousBootstrapVersion || beforeFunction != afterFunction || queueIdentity != 1 || runningAttempts != 0 {
					t.Fatalf("refused queue takeover mutated state: marker=%q queueMarker=%q identity=%d running=%d functionChanged=%v", marker, queueMarker, queueIdentity, runningAttempts, beforeFunction != afterFunction)
				}
				return
			}
			if err != nil {
				t.Fatalf("Bootstrap() exact legacy queue = %v", err)
			}
			if err := db.RequireCurrentBootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			var queueMarker string
			var publicRoutineACLs, archiveTriggers int
			if err := db.pool.QueryRow(t.Context(), `select
  (select version from pgboss_v10.go_storage_queue_identity where singleton=true),
  (select count(*) from pg_proc p join pg_namespace n on n.oid=p.pronamespace
   cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
   where n.nspname='pgboss_v10' and acl.grantee=0),
  (select count(*) from pgboss_v10.queue q join pg_trigger t
   on t.tgrelid=to_regclass(format('pgboss_v10.%I',q.partition_name))
				where q.name='v10-upgrade-exactly-once' and not t.tgisinternal)
`).Scan(&queueMarker, &publicRoutineACLs, &archiveTriggers); err != nil {
				t.Fatal(err)
			}
			if queueMarker != CurrentBootstrapVersion || publicRoutineACLs != 0 || archiveTriggers != 2 {
				t.Fatalf("upgraded queue state: marker=%q publicACLs=%d archiveTriggers=%d", queueMarker, publicRoutineACLs, archiveTriggers)
			}
		})
	}
}
