package database

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/auth"
)

func TestBootstrapNativeRLSHelpersAndRequestScopeIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.buckets(id,name) values('scope-bucket','scope-bucket');
insert into storage.objects(bucket_id,name,metadata,version)
values('scope-bucket','folder/file.txt','{"size":12}'::jsonb,'scope-version');
create policy scope_insert on storage.objects for insert to authenticated
with check(storage.allow_only_operation('object.upload'))`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	var bucketSize int64
	var sizeBucket, filenameVolatility string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select s.size,s.bucket_id,
  (select provolatile::text from pg_proc where oid='storage.filename(text)'::regprocedure)
from storage.get_size_by_bucket() s where s.bucket_id='scope-bucket'`).Scan(&bucketSize, &sizeBucket, &filenameVolatility)
	}); err != nil {
		t.Fatal(err)
	}
	if bucketSize != 12 || sizeBucket != "scope-bucket" || filenameVolatility != "i" {
		t.Fatalf("native helper metadata: size=%d bucket=%q filename volatility=%q", bucketSize, sizeBucket, filenameVolatility)
	}

	claims := auth.Claims{
		Role: "authenticated",
		Sub:  "00000000-0000-0000-0000-000000000123",
		Raw: map[string]any{
			"role": "authenticated",
			"sub":  "00000000-0000-0000-0000-000000000123",
		},
	}
	ctx := WithRequestScope(t.Context(), RequestScope{
		JWT:       "scope.jwt.token",
		Headers:   map[string]any{"host": "storage.example", "x-policy": "allowed"},
		Method:    "POST",
		Path:      "/object/list/scope-bucket?limit=10",
		Operation: "storage.object.list",
	})
	if err := db.WithScope(ctx, claims, "tenant-scope", func(tx pgx.Tx) error {
		var currentUser, role, token, sub, rawClaims, headers, method, path, operation, tenant, allowDelete string
		var only, anyOperation bool
		var folders []string
		var filename, extension string
		if err := tx.QueryRow(ctx, `select
current_user,
current_setting('request.jwt.claim.role',true),
current_setting('request.jwt',true),
current_setting('request.jwt.claim.sub',true),
current_setting('request.jwt.claims',true),
current_setting('request.headers',true),
current_setting('request.method',true),
current_setting('request.path',true),
storage.operation(),
current_setting('storage.tenant_id',true),
current_setting('storage.allow_delete_query',true),
storage.allow_only_operation('object.list'),
storage.allow_any_operation(array['object.get_authenticated','storage.object.list']),
storage.foldername('folder/file.txt'),
storage.filename('folder/file.txt'),
storage.extension('folder/file.txt')`).Scan(
			&currentUser, &role, &token, &sub, &rawClaims, &headers, &method, &path,
			&operation, &tenant, &allowDelete, &only, &anyOperation, &folders, &filename, &extension,
		); err != nil {
			return err
		}
		if currentUser != "authenticated" || role != claims.Role || token != "scope.jwt.token" || sub != claims.Sub ||
			rawClaims != `{"role":"authenticated","sub":"00000000-0000-0000-0000-000000000123"}` ||
			headers != `{"host":"storage.example","x-policy":"allowed"}` ||
			method != "POST" || path != "/object/list/scope-bucket?limit=10" || operation != "storage.object.list" ||
			tenant != "tenant-scope" || allowDelete != "true" || !only || !anyOperation ||
			len(folders) != 1 || folders[0] != "folder" || filename != "file.txt" || extension != "txt" {
			t.Fatalf("request/helper scope mismatch: user=%q role=%q token=%q sub=%q claims=%q headers=%q method=%q path=%q operation=%q tenant=%q delete=%q only=%v any=%v folders=%v filename=%q extension=%q",
				currentUser, role, token, sub, rawClaims, headers, method, path, operation, tenant, allowDelete, only, anyOperation, folders, filename, extension)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	uploadCtx := WithRequestScope(t.Context(), RequestScope{Operation: "storage.object.upload"})
	err := db.WithScope(uploadCtx, claims, "tenant-scope", func(tx pgx.Tx) error {
		_, err := tx.Exec(uploadCtx, `select storage.can_insert_object($1,$2,$3,$4)`,
			"scope-bucket", "probe.txt", claims.Sub, []byte(`{"size":1}`))
		return err
	})
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "PT200" || pgErr.Message != "ROLLBACK" {
		t.Fatalf("can_insert_object error = %v", err)
	}
	var probeRows int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*) from storage.objects where bucket_id='scope-bucket' and name='probe.txt'`).Scan(&probeRows)
	}); err != nil {
		t.Fatal(err)
	}
	if probeRows != 0 {
		t.Fatalf("can_insert_object probe persisted %d rows", probeRows)
	}
}

func TestCurrentBootstrapRejectsHelperControlPlaneAndQueueMarkerDriftIntegration(t *testing.T) {
	for _, test := range []struct {
		name          string
		drift         string
		want          string
		bootstrapWant string
		readinessWant string
	}{
		{name: "helper volatility", drift: `alter function storage.extension(text) volatile`, want: "storage.extension(text)"},
		{name: "helper body", drift: `create or replace function storage.allow_only_operation(expected_operation text) returns boolean language sql stable as 'select true'`, want: "storage.allow_only_operation(text)"},
		{name: "helper ACL", drift: `revoke execute on function storage.operation() from public,anon`, want: "storage.operation()"},
		{name: "constraint definition", drift: `alter table storage.objects drop constraint objects_bucket_id_fkey; alter table storage.objects add constraint objects_bucket_id_fkey foreign key(bucket_id) references storage.buckets(id) on delete cascade`, want: "storage.objects.objects_bucket_id_fkey"},
		{name: "index definition", drift: `drop index storage.idx_multipart_parts_upload_number; create index idx_multipart_parts_upload_number on storage.s3_multipart_uploads_parts(part_number,upload_id)`, want: "storage.idx_multipart_parts_upload_number"},
		{name: "trigger definition", drift: `drop trigger admin_metrics_config_notify_trigger on storage.admin_metrics_config; create trigger admin_metrics_config_notify_trigger after update on storage.admin_metrics_config for each statement execute function storage.admin_metrics_config_notify_trigger()`, want: "storage.admin_metrics_config.admin_metrics_config_notify_trigger"},
		{name: "pgboss routine body", drift: `create or replace function pgboss_v10.delete_queue(queue_name text) returns void language plpgsql as 'begin null; end'`, want: "pgboss_v10 core shape"},
		{name: "pgboss exactly-once index missing", drift: `
select pgboss_v10.create_queue('readiness-index-missing','{"policy":"exactly_once"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name from pgboss_v10.queue q where q.name='readiness-index-missing';
  execute format('drop index pgboss_v10.%I',partition_name||'_i6');
end
$drift$`, want: "pgboss_v10 core shape"},
		{name: "pgboss exactly-once index definition", drift: `
select pgboss_v10.create_queue('readiness-index-definition','{"policy":"exactly_once"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name from pgboss_v10.queue q where q.name='readiness-index-definition';
  execute format('drop index pgboss_v10.%I',partition_name||'_i6');
  execute format('create index %I on pgboss_v10.%I(name,singleton_key)',partition_name||'_i6',partition_name);
end
$drift$`, want: "pgboss_v10 core shape"},
		{name: "pgboss dynamic index definition", drift: `
select pgboss_v10.create_queue('readiness-dynamic-index','{"policy":"singleton"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name from pgboss_v10.queue q where q.name='readiness-dynamic-index';
  execute format('drop index pgboss_v10.%I',partition_name||'_i1');
  execute format('create index %I on pgboss_v10.%I(name,singleton_key)',partition_name||'_i1',partition_name);
end
$drift$`, want: "pgboss_v10 core shape"},
		{name: "pgboss dynamic constraint", drift: `
select pgboss_v10.create_queue('readiness-dynamic-constraint','{"policy":"singleton"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name from pgboss_v10.queue q where q.name='readiness-dynamic-constraint';
  execute format('alter table pgboss_v10.%I drop constraint q_fkey',partition_name);
end
$drift$`, want: "pgboss_v10 core shape"},
		{name: "pgboss dynamic partition bound", drift: `
select pgboss_v10.create_queue('readiness-dynamic-bound','{"policy":"singleton"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name from pgboss_v10.queue q where q.name='readiness-dynamic-bound';
  execute format('alter table pgboss_v10.job detach partition pgboss_v10.%I',partition_name);
  execute format('alter table pgboss_v10.job attach partition pgboss_v10.%I for values in (%L)',partition_name,'readiness-dynamic-bound-drifted');
end
$drift$`, want: "pgboss_v10 core shape"},
		{name: "sensitive relation ACL", drift: `grant select on storage.admin_tenants to anon`, want: "sensitive relation privileges", bootstrapWant: "unsafe migration source", readinessWant: "not backed by a completed Go ownership audit"},
		{name: "vector deletion saga ACL", drift: `grant select on storage.vector_index_deletions to service_role`, want: "sensitive relation privileges", bootstrapWant: "unsafe migration source", readinessWant: "not backed by a completed Go ownership audit"},
		{name: "vector deletion saga column", drift: `alter table storage.vector_index_deletions drop column updated_at`, want: "storage.vector_index_deletions.updated_at"},
		{name: "vector deletion saga RLS", drift: `alter table storage.vector_index_deletions disable row level security`, want: "RLS disabled on storage.vector_index_deletions"},
		{name: "sensitive routine ACL", drift: `grant execute on function public.tenants_update_notify_trigger() to service_role`, want: "sensitive routine privileges", bootstrapWant: "unsafe migration source", readinessWant: "not backed by a completed Go ownership audit"},
		{name: "tenant required column", drift: `alter table public.tenants drop column anon_key`, want: "public.tenants.anon_key"},
		{name: "queue identity row", drift: `delete from pgboss_v10.go_storage_queue_identity`, want: "ownership marker"},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if err := db.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.pool.Exec(t.Context(), test.drift); err != nil {
				t.Fatal(err)
			}
			bootstrapWant := test.bootstrapWant
			if bootstrapWant == "" {
				bootstrapWant = test.want
			}
			if err := db.Bootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), bootstrapWant) {
				t.Fatalf("Bootstrap() after %s = %v, want invariant containing %q", test.name, err, bootstrapWant)
			}
			readinessWant := test.readinessWant
			if readinessWant == "" {
				readinessWant = test.want
			}
			if err := db.RequireCurrentBootstrap(t.Context()); err == nil || !strings.Contains(err.Error(), readinessWant) {
				t.Fatalf("RequireCurrentBootstrap() after %s = %v, want invariant containing %q", test.name, err, readinessWant)
			}
		})
	}
}

func TestQueueACLDriftFailsMainAndDedicatedReadinessIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `
grant usage on schema pgboss_v10 to anon;
grant select on pgboss_v10.queue to anon;
grant execute on function pgboss_v10.create_queue(text,json) to anon`); err != nil {
		t.Fatal(err)
	}
	for name, check := range map[string]func(context.Context) error{
		"main bootstrap":            db.Bootstrap,
		"main readiness":            db.RequireCurrentBootstrap,
		"dedicated bootstrap":       db.BootstrapQueue,
		"dedicated queue readiness": db.RequireQueueReady,
	} {
		t.Run(name, func(t *testing.T) {
			if err := check(t.Context()); err == nil || !strings.Contains(err.Error(), "pg-boss") {
				t.Fatalf("%s after queue ACL drift = %v, want pg-boss safety refusal", name, err)
			}
		})
	}
}
