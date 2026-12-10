package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// This test creates two separate PostgreSQL databases on the server named by
// GO_STORAGE_TEST_DATABASE_URL. The configured user must have CREATEDB.
func TestTenantDataPlaneWorkerDrainsIndependentDatabaseIntegration(t *testing.T) {
	controlDB, _ := newDisposableTenantQueueDatabase(t, "control")
	tenantDB, tenantDatabaseURL := newDisposableTenantQueueDatabase(t, "tenant")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}
	if err := tenantDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap tenant database: %v", err)
	}

	received := make(chan webhookJob, 520)
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var envelope struct {
			Event  webhookEvent `json:"event"`
			Tenant struct {
				Ref string `json:"ref"`
			} `json:"tenant"`
		}
		if err := json.NewDecoder(r.Body).Decode(&envelope); err != nil {
			t.Errorf("decode webhook: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		job := webhookJob{Event: envelope.Event}
		job.Tenant.Ref = envelope.Tenant.Ref
		received <- job
		w.WriteHeader(http.StatusNoContent)
	}))
	defer webhook.Close()

	const (
		tenantID      = "queue-tenant-a"
		encryptionKey = "tenant-queue-integration-key"
	)
	encrypt := func(value string) string {
		t.Helper()
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key,disable_events)
values
  ('queue-tenant-bad',$2,'not-an-openssl-envelope',$4,$5,null),
  ($1,$2,$3,$4,$5,array['Webhook:ObjectCreated:Put:images/disabled.png'])`, tenantID, encrypt("anon"), encrypt(tenantDatabaseURL), encrypt("jwt"), encrypt("service"))
		return err
	}); err != nil {
		t.Fatalf("insert control tenant: %v", err)
	}

	cfg := config.Config{
		MultiTenant:                 true,
		EncryptionKey:               encryptionKey,
		PGQueueEnabled:              true,
		PGQueuePollInterval:         10 * time.Millisecond,
		PGQueueRetryLimit:           3,
		PGQueueTenantBatchSize:      2,
		PGQueueTenantJobLimit:       600,
		PGQueueTenantConnectTimeout: 2 * time.Second,
		WebhookURL:                  webhook.URL,
		StorageS3Region:             "us-east-1",
		StorageBackend:              "file",
		StorageFileRoot:             t.TempDir(),
	}
	tenantQueue := New(tenantDB, cfg)
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values('queue-empty','queue-empty')`); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata,created_at)
select 'queue-empty','object-'||value::text,gen_random_uuid()::text,jsonb_build_object('size',value),now()-interval '1 minute'
from generate_series(1,501) value`)
		return err
	}); err != nil {
		t.Fatalf("seed tenant empty bucket: %v", err)
	}
	if queued, err := tenantQueue.EnqueueEmptyBucket(t.Context(), storage.EmptyBucketEvent{TenantID: tenantID, BucketID: "queue-empty", Before: time.Now().UTC()}); err != nil || !queued {
		t.Fatalf("enqueue tenant empty bucket: queued=%v err=%v", queued, err)
	}
	if err := tenantQueue.EnqueueLifecycle(t.Context(), storage.LifecycleEvent{
		Type: "ObjectCreated:Put", TenantID: "queue-tenant-other", BucketID: "images", Name: "must-not-send.png", Version: "bad",
	}); err != nil {
		t.Fatalf("enqueue mismatched tenant outbox job: %v", err)
	}
	if err := tenantQueue.EnqueueLifecycle(t.Context(), storage.LifecycleEvent{
		Type: "ObjectCreated:Put", TenantID: tenantID, BucketID: "images", Name: "cat.png", Version: "v1",
	}); err != nil {
		t.Fatalf("enqueue tenant outbox job: %v", err)
	}
	if err := tenantQueue.EnqueueLifecycle(t.Context(), storage.LifecycleEvent{
		Type: "ObjectCreated:Put", TenantID: tenantID, BucketID: "images", Name: "disabled.png", Version: "v2",
	}); err != nil {
		t.Fatalf("enqueue disabled tenant outbox job: %v", err)
	}
	// A control-plane job accidentally present in the tenant database must not
	// be claimed by the tenant poller.
	if err := tenantQueue.EnqueueTenantMigration(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("enqueue tenant control-plane sentinel: %v", err)
	}

	assertQueueJobCount(t, controlDB, WebhookQueueName, "created", 0)
	assertQueueJobCount(t, tenantDB, WebhookQueueName, "created", 3)

	workerCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- New(controlDB, cfg).RunTenantDataPlane(workerCtx) }()
	deadline := time.Now().Add(15 * time.Second)
	for {
		var remaining int
		if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id='queue-empty'`).Scan(&remaining)
		}); err != nil {
			t.Fatal(err)
		}
		if remaining == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("tenant EmptyBucket left %d objects", remaining)
		}
		time.Sleep(10 * time.Millisecond)
	}
	const expectedCompletedWebhooks = 503 // cat + disabled + 501 empty-bucket removals
	for queueJobCount(t, tenantDB, WebhookQueueName, "completed") != expectedCompletedWebhooks {
		if time.Now().After(deadline) {
			t.Fatalf("completed tenant webhooks did not reach %d", expectedCompletedWebhooks)
		}
		time.Sleep(10 * time.Millisecond)
	}
	seenCreated := false
	removed := 0
	for index := 0; index < 502; index++ {
		select {
		case job := <-received:
			if job.Tenant.Ref != tenantID {
				t.Fatalf("unexpected webhook tenant: %#v", job)
			}
			switch job.Event.Type {
			case "ObjectCreated:Put":
				if seenCreated || job.Event.Payload["name"] != "cat.png" {
					t.Fatalf("unexpected created webhook: %#v", job)
				}
				seenCreated = true
			case "ObjectRemoved:Delete":
				if job.Event.Payload["bucketId"] != "queue-empty" || job.Event.Payload["metadata"] == nil {
					t.Fatalf("unexpected empty-bucket webhook: %#v", job)
				}
				removed++
			default:
				t.Fatalf("unexpected webhook: %#v", job)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("received %d of 502 expected tenant webhooks", index)
		}
	}
	if !seenCreated || removed != 501 {
		t.Fatalf("tenant webhook counts: created=%v removed=%d", seenCreated, removed)
	}
	select {
	case unexpected := <-received:
		t.Fatalf("disabled or mismatched webhook was delivered: %#v", unexpected)
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("tenant worker shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("tenant worker did not stop after cancellation")
	}

	assertQueueJobCount(t, tenantDB, WebhookQueueName, "completed", expectedCompletedWebhooks)
	assertQueueJobCount(t, tenantDB, WebhookQueueName, "retry", 1)
	assertQueueJobCount(t, controlDB, WebhookQueueName, "completed", 0)
	assertQueueJobCount(t, tenantDB, TenantMigrationQueueName, "created", 1)
	if completed := queueJobCount(t, tenantDB, ObjectAdminDeleteAllBeforeQueueName, "completed"); completed < 2 {
		t.Fatalf("completed recursive empty-bucket jobs = %d, want at least 2", completed)
	}
}

func TestFullFleetMigrationEnqueueWalksAllOutstandingTenantsIntegration(t *testing.T) {
	controlDB, _ := newDisposableTenantQueueDatabase(t, "full_fleet")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}

	// Keep the page size below the outstanding count. These rows must all be
	// scheduled before any worker has a chance to update their status.
	outstanding := []string{"fleet-01", "fleet-02", "fleet-03", "fleet-04", "fleet-05"}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		for _, tenantID := range outstanding {
			if _, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values ($1,'anon','postgres://unused','jwt','service')`, tenantID); err != nil {
				return err
			}
		}
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key,migrations_version,migrations_status)
values ('fleet-completed','anon','postgres://unused','jwt','service',$1,'COMPLETED')`, database.CurrentBootstrapVersion)
		return err
	}); err != nil {
		t.Fatalf("insert fleet tenants: %v", err)
	}

	q := New(controlDB, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3})
	if err := q.enqueueAllOutstandingMigrations(t.Context(), 2); err != nil {
		t.Fatalf("enqueue full fleet: %v", err)
	}
	assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "created", len(outstanding))

	// A second startup pass must be finite and preserve singleton semantics;
	// jobs have not changed the tenants' statuses yet.
	if err := q.enqueueAllOutstandingMigrations(t.Context(), 2); err != nil {
		t.Fatalf("repeat full-fleet enqueue: %v", err)
	}
	assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "created", len(outstanding))

	got := map[string]bool{}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(t.Context(), `
select data from pgboss_v10.job
where name=$1 and state='created'::pgboss_v10.job_state`, TenantMigrationQueueName)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			var job tenantMigrationJob
			if err := json.Unmarshal(raw, &job); err != nil {
				return err
			}
			got[job.TenantID] = true
		}
		return rows.Err()
	}); err != nil {
		t.Fatalf("read migration jobs: %v", err)
	}
	for _, tenantID := range outstanding {
		if !got[tenantID] {
			t.Errorf("outstanding tenant %q was not enqueued", tenantID)
		}
	}
	if got["fleet-completed"] {
		t.Fatal("completed tenant was enqueued")
	}
}

func TestMigrationPeriodicRescanAdvancesAndWrapsIntegration(t *testing.T) {
	controlDB, _ := newDisposableTenantQueueDatabase(t, "migration_rescan_cursor")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		for i := 1; i <= 5; i++ {
			if _, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values($1,'anon','postgres://unused','jwt','service')`, fmt.Sprintf("periodic-rescan-%02d", i)); err != nil {
				return err
			}
		}
		// cursor_id is intentionally not unique for native compatibility. A
		// cursor that tracks only the integer would strand tenants sharing the
		// page boundary, so exercise the (cursor_id,id) keyset here.
		_, err := tx.Exec(t.Context(), `update public.tenants
set cursor_id=(select min(cursor_id) from public.tenants where id like 'periodic-rescan-%')
where id like 'periodic-rescan-%'`)
		return err
	}); err != nil {
		t.Fatalf("insert rescan tenants: %v", err)
	}

	q := New(controlDB, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3})
	var after tenantMigrationScanCursor
	for _, wantJobs := range []int{2, 4, 5} {
		var err error
		after, err = q.enqueueOutstandingMigrationBatch(t.Context(), after, 2)
		if err != nil {
			t.Fatalf("enqueue periodic migration batch: %v", err)
		}
		assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "created", wantJobs)
	}
	var highCursorScheduled, lowCursorOutstanding bool
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
  exists(select 1 from pgboss_v10.job where name=$1 and data->'tenant'->>'ref'='periodic-rescan-05' and state='created'),
  (select count(*)=2 from pgboss_v10.job where name=$1 and data->'tenant'->>'ref' in ('periodic-rescan-01','periodic-rescan-02') and state='created')`, TenantMigrationQueueName).
			Scan(&highCursorScheduled, &lowCursorOutstanding)
	}); err != nil {
		t.Fatal(err)
	}
	if !highCursorScheduled || !lowCursorOutstanding {
		t.Fatalf("rescan fairness highScheduled=%t lowOutstanding=%t", highCursorScheduled, lowCursorOutstanding)
	}

	var err error
	after, err = q.enqueueOutstandingMigrationBatch(t.Context(), after, 2)
	if err != nil {
		t.Fatalf("wrap periodic migration cursor: %v", err)
	}
	if after != (tenantMigrationScanCursor{}) {
		t.Fatalf("migration cursor after end = %+v, want wrap to zero", after)
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `update pgboss_v10.job
set state='failed',completed_on=now()
where name=$1 and data->'tenant'->>'ref'='periodic-rescan-01' and state='created'`, TenantMigrationQueueName)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("released low-cursor singleton jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatalf("release low-cursor singleton: %v", err)
	}
	after, err = q.enqueueOutstandingMigrationBatch(t.Context(), after, 2)
	if err != nil {
		t.Fatalf("retry wrapped periodic migration batch: %v", err)
	}
	if after == (tenantMigrationScanCursor{}) {
		t.Fatal("wrapped migration scan did not advance through the first page")
	}
	assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "created", 5)
	assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "failed", 1)
}

func TestFullFleetMigrationRescansAfterPreviousGenerationSingletonReleasesIntegration(t *testing.T) {
	controlDB, _ := newDisposableTenantQueueDatabase(t, "full_fleet_rescan_control")
	_, tenantDatabaseURL := newDisposableTenantQueueDatabase(t, "full_fleet_rescan_tenant")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}

	const (
		tenantID      = "full-fleet-rescan-tenant"
		encryptionKey = "full-fleet-rescan-encryption-key"
		oldGeneration = "go-storage-bootstrap-v10"
	)
	encrypt := func(value string) string {
		t.Helper()
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values($1,$2,$3,$4,$5)`, tenantID, encrypt("anon"), encrypt(tenantDatabaseURL), encrypt("jwt"), encrypt("service"))
		return err
	}); err != nil {
		t.Fatalf("insert outstanding tenant: %v", err)
	}

	cfg := config.Config{
		EncryptionKey:           encryptionKey,
		PGQueueEnabled:          true,
		PGQueuePollInterval:     10 * time.Millisecond,
		PGQueueRetryLimit:       0,
		DBMigrationStrategy:     "full_fleet",
		DBMigrationBatchSize:    1,
		DBMigrationPollInterval: 20 * time.Millisecond,
		StorageBackend:          "file",
		StorageFileRoot:         t.TempDir(),
	}
	q := New(controlDB, cfg)
	if err := q.EnqueueTenantMigration(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("seed migration singleton: %v", err)
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `
update pgboss_v10.job
set data=jsonb_set(data,'{upToMigration}',to_jsonb($3::text),false),retry_limit=0
where name=$1 and singleton_key=$2 and state='created'`, TenantMigrationQueueName, "migrations_"+tenantID, oldGeneration)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("updated old singleton jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatalf("make previous-generation singleton: %v", err)
	}

	// The fixed exactly-once singleton deliberately rejects the first current
	// generation enqueue while the previous-generation job is still pending.
	if err := q.EnqueueTenantMigration(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("enqueue current generation behind old singleton: %v", err)
	}
	var oldBefore, currentBefore int
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
  count(*) filter(where data->>'upToMigration'=$3)::int,
  count(*) filter(where data->>'upToMigration'=$4)::int
from pgboss_v10.job
where name=$1 and singleton_key=$2 and state in ('created','retry','active')`, TenantMigrationQueueName,
			"migrations_"+tenantID, oldGeneration, database.CurrentBootstrapVersion).Scan(&oldBefore, &currentBefore)
	}); err != nil {
		t.Fatal(err)
	}
	if oldBefore != 1 || currentBefore != 0 {
		t.Fatalf("singleton conflict jobs old/current = %d/%d, want 1/0", oldBefore, currentBefore)
	}

	workerCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(workerCtx) }()
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(20 * time.Millisecond)
	defer poll.Stop()
	var currentCompleted, oldFailed bool
	var migrationVersion, migrationStatus string
	for !(currentCompleted && oldFailed && migrationVersion == database.CurrentBootstrapVersion && migrationStatus == "COMPLETED") {
		if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select
  exists(select 1 from pgboss_v10.job where name=$1 and data->'tenant'->>'ref'=$2 and data->>'upToMigration'=$3 and state='completed') or
    exists(select 1 from pgboss_v10.archive where name=$1 and data->'tenant'->>'ref'=$2 and data->>'upToMigration'=$3 and state='completed'),
  exists(select 1 from pgboss_v10.job where name=$1 and data->'tenant'->>'ref'=$2 and data->>'upToMigration'=$4 and state='failed') or
    exists(select 1 from pgboss_v10.archive where name=$1 and data->'tenant'->>'ref'=$2 and data->>'upToMigration'=$4 and state='failed'),
  coalesce((select migrations_version from public.tenants where id=$2),''),
  coalesce((select migrations_status from public.tenants where id=$2),'')`, TenantMigrationQueueName, tenantID,
				database.CurrentBootstrapVersion, oldGeneration).Scan(&currentCompleted, &oldFailed, &migrationVersion, &migrationStatus)
		}); err != nil {
			cancel()
			t.Fatal(err)
		}
		if currentCompleted && oldFailed && migrationVersion == database.CurrentBootstrapVersion && migrationStatus == "COMPLETED" {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("full-fleet worker exited before recovery: %v", err)
		case <-deadline.C:
			cancel()
			t.Fatalf("current generation was not recovered: completed=%t oldFailed=%t version=%q status=%q",
				currentCompleted, oldFailed, migrationVersion, migrationStatus)
		case <-poll.C:
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stop full-fleet worker: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("full-fleet worker did not stop")
	}
}

func TestQueueDisabledTenantMigrationResetRunsSynchronouslyIntegration(t *testing.T) {
	controlDB, _ := newDisposableTenantQueueDatabase(t, "reset_control")
	tenantDB, tenantDatabaseURL := newDisposableTenantQueueDatabase(t, "reset_tenant")
	if err := controlDB.Bootstrap(t.Context()); err != nil {
		t.Fatalf("bootstrap control database: %v", err)
	}

	const encryptionKey = "tenant-reset-integration-key"
	encrypt := func(value string) string {
		t.Helper()
		encoded, err := auth.EncryptOpenSSL(value, encryptionKey)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key)
values
  ('reset-ok',$1,$2,$3,$4),
  ('reset-fail',$1,$5,$3,$4),
  ('reset-invalid',$1,$2,$3,$4)`,
			encrypt("anon"), encrypt(tenantDatabaseURL), encrypt("jwt"), encrypt("service"), encrypt("not-a-postgres-url"))
		return err
	}); err != nil {
		t.Fatalf("insert reset tenants: %v", err)
	}

	q := New(controlDB, config.Config{MultiTenant: true, EncryptionKey: encryptionKey, PGQueueEnabled: false})
	if err := q.EnqueueTenantMigrationReset(t.Context(), "reset-ok", database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("synchronous reset: %v", err)
	}
	var version, status string
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select migrations_version,migrations_status from public.tenants where id='reset-ok'`).Scan(&version, &status)
	}); err != nil {
		t.Fatalf("read successful reset state: %v", err)
	}
	if version != database.CurrentBootstrapVersion || status != "COMPLETED" {
		t.Fatalf("successful reset state = (%q,%q)", version, status)
	}
	var bucketsTable bool
	if err := tenantDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select to_regclass('storage.buckets') is not null").Scan(&bucketsTable)
	}); err != nil {
		t.Fatalf("check tenant bootstrap: %v", err)
	}
	if !bucketsTable {
		t.Fatal("synchronous reset did not bootstrap tenant database")
	}
	assertQueueJobCount(t, controlDB, TenantMigrationQueueName, "created", 0)

	if err := q.EnqueueTenantMigrationReset(t.Context(), "reset-fail", database.CurrentBootstrapVersion); err == nil {
		t.Fatal("reset with unreachable tenant database unexpectedly succeeded")
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(migrations_version,''),migrations_status from public.tenants where id='reset-fail'`).Scan(&version, &status)
	}); err != nil {
		t.Fatalf("read failed reset state: %v", err)
	}
	if version != "" || status != "FAILED" {
		t.Fatalf("failed reset state = (%q,%q)", version, status)
	}

	if err := q.EnqueueTenantMigrationReset(t.Context(), "reset-invalid", "not-a-supported-migration"); err == nil || !strings.Contains(err.Error(), "unsupported migration") {
		t.Fatalf("unsupported migration error = %v", err)
	}
	if err := controlDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select coalesce(migrations_status,'') from public.tenants where id='reset-invalid'`).Scan(&status)
	}); err != nil {
		t.Fatalf("read invalid reset state: %v", err)
	}
	if status != "" {
		t.Fatalf("unsupported reset changed state to %q", status)
	}
}

func TestValidateDataPlaneTenant(t *testing.T) {
	webhookRaw, _ := json.Marshal(webhookJob{Tenant: struct {
		Ref  string `json:"ref"`
		Host string `json:"host"`
	}{Ref: "tenant-a"}})
	objectRaw, _ := json.Marshal(objectAdminDeleteJob{Tenant: struct {
		Ref string `json:"ref"`
	}{Ref: "tenant-a"}})
	blobRaw, _ := json.Marshal(blobDeleteJob{TenantID: "tenant-a", Key: "tenant-a/__tus/id"})
	tests := []struct {
		name string
		job  Job
	}{
		{name: "webhook", job: Job{Name: WebhookQueueName, Data: webhookRaw}},
		{name: "object delete", job: Job{Name: ObjectAdminDeleteQueueName, Data: objectRaw}},
		{name: "blob delete", job: Job{Name: BlobDeleteQueueName, Data: blobRaw}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateDataPlaneTenant(test.job, "tenant-a"); err != nil {
				t.Fatalf("matching tenant rejected: %v", err)
			}
			if err := validateDataPlaneTenant(test.job, "tenant-b"); err == nil {
				t.Fatal("cross-tenant payload unexpectedly accepted")
			}
		})
	}
}

func TestWebhookDisabledMatchesNativeKeys(t *testing.T) {
	payload := webhookJob{Event: webhookEvent{
		Type:    "ObjectCreated:Put",
		Payload: map[string]any{"bucketId": "images", "name": "cat.png"},
	}}
	payload.Tenant.Ref = "tenant-a"
	for _, disabledKey := range []string{
		"Webhook:ObjectCreated:Put",
		"Webhook:ObjectCreated:Put:images/cat.png",
	} {
		q := New(nil, config.Config{TenantDisableEvents: []string{disabledKey}})
		disabled, err := q.webhookDisabled(t.Context(), payload)
		if err != nil || !disabled {
			t.Fatalf("disabled key %q = %v, %v", disabledKey, disabled, err)
		}
	}
	q := New(nil, config.Config{TenantDisableEvents: []string{"Webhook:ObjectRemoved:Delete"}})
	disabled, err := q.webhookDisabled(t.Context(), payload)
	if err != nil || disabled {
		t.Fatalf("unrelated key disabled=%v err=%v", disabled, err)
	}
}

func TestObjectDeleteRejectsCrossNamespacePath(t *testing.T) {
	payload := objectAdminDeleteJob{Name: "folder/../../tenant-b/object", BucketID: "bucket"}
	payload.Tenant.Ref = "tenant-a"
	raw, _ := json.Marshal(payload)
	if err := New(nil, config.Config{}).runObjectAdminDelete(t.Context(), Job{Name: ObjectAdminDeleteQueueName, Data: raw}); err == nil {
		t.Fatal("object delete accepted a cross-namespace path")
	}
}

func assertQueueJobCount(t *testing.T, db *database.Pool, name, state string, want int) {
	t.Helper()
	got := queueJobCount(t, db, name, state)
	if got != want {
		t.Fatalf("%s jobs in %s state = %d, want %d", name, state, got, want)
	}
}

func queueJobCount(t *testing.T, db *database.Pool, name, state string) int {
	t.Helper()
	var got int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select (
  select count(*) from pgboss_v10.job where name=$1 and state=$2::pgboss_v10.job_state
) + (
  select count(*) from pgboss_v10.archive where name=$1 and state=$2::pgboss_v10.job_state
)`, name, state).Scan(&got)
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func newDisposableTenantQueueDatabase(t *testing.T, label string) (*database.Pool, string) {
	t.Helper()
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	baseConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		t.Fatalf("parse GO_STORAGE_TEST_DATABASE_URL: %v", err)
	}
	maintenanceConfig := baseConfig.Copy()
	maintenanceConfig.ConnConfig.Database = "postgres"
	maintenanceConfig.MaxConns = 1
	admin, err := pgxpool.NewWithConfig(t.Context(), maintenanceConfig)
	if err != nil {
		t.Fatalf("open maintenance database: %v", err)
	}
	if err := admin.Ping(t.Context()); err != nil {
		admin.Close()
		t.Fatalf("ping maintenance database: %v", err)
	}
	databaseName := "go_storage_tenant_queue_" + label + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(t.Context(), "create database "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		admin.Close()
		t.Fatalf("create disposable %s database: %v", label, err)
	}
	targetURL, err := url.Parse(databaseURL)
	if err != nil || targetURL.Scheme == "" {
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("GO_STORAGE_TEST_DATABASE_URL must be a PostgreSQL URL: %v", err)
	}
	targetURL.Path = "/" + databaseName
	target, err := database.Open(t.Context(), targetURL.String())
	if err != nil {
		_, _ = admin.Exec(t.Context(), "drop database "+pgx.Identifier{databaseName}.Sanitize())
		admin.Close()
		t.Fatalf("open disposable %s database: %v", label, err)
	}
	t.Cleanup(func() {
		target.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = admin.Exec(ctx, `select pg_terminate_backend(pid) from pg_stat_activity where datname=$1`, databaseName)
		if _, err := admin.Exec(ctx, "drop database if exists "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
			t.Errorf("drop disposable %s database: %v", label, err)
		}
		admin.Close()
	})
	return target, targetURL.String()
}
