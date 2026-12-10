package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestAdminMigrationFleetContractIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	prefix := "admin-migration-" + strings.ReplaceAll(uuid.NewString(), "-", "") + "-"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, _ = tx.Exec(ctx, "delete from pgboss_v10.job where name=$1 and data->'tenant'->>'ref' like $2", queue.TenantMigrationQueueName, prefix+"%")
			_, err := tx.Exec(ctx, "delete from public.tenants where id like $1", prefix+"%")
			return err
		})
	})
	var startingCursor int64
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select coalesce(max(cursor_id),0) from public.tenants").Scan(&startingCursor)
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		for i := 0; i < 53; i++ {
			status := "FAILED"
			version := "old"
			if i == 52 {
				status = "COMPLETED"
				version = database.CurrentBootstrapVersion
			}
			if _, err := tx.Exec(t.Context(), `
insert into public.tenants(id,anon_key,database_url,jwt_secret,service_key,migrations_version,migrations_status)
values($1,'anon','database','jwt','service',$2,$3)`, fmt.Sprintf("%s%02d", prefix, i), version, status); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		MultiTenant:          true,
		PGQueueEnabled:       true,
		PGQueueRetryLimit:    3,
		DBMigrationBatchSize: 7,
		AdminAPIKeys:         []string{"admin-key"},
	}
	admin := NewAdmin(cfg, storage.New(db, nil, "default"))

	first := adminMigrationRequest(t, admin, http.MethodGet, fmt.Sprintf("/migrations/failed?cursor=%d", startingCursor), nil)
	if first.Code != http.StatusOK {
		t.Fatalf("failed page 1 = %d %s", first.Code, first.Body.String())
	}
	var firstPage struct {
		Next int64            `json:"next_cursor_id"`
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatal(err)
	}
	if len(firstPage.Data) != adminFailedPageSize || firstPage.Next <= 0 {
		t.Fatalf("failed page 1 = len %d next %d", len(firstPage.Data), firstPage.Next)
	}
	second := adminMigrationRequest(t, admin, http.MethodGet, fmt.Sprintf("/migrations/failed?cursor=%d", firstPage.Next), nil)
	var secondPage struct {
		Next *int64           `json:"next_cursor_id"`
		Data []map[string]any `json:"data"`
	}
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatal(err)
	}
	if second.Code != http.StatusOK || len(secondPage.Data) != 2 || secondPage.Next == nil {
		t.Fatalf("failed page 2 = status %d len %d next %#v body %s", second.Code, len(secondPage.Data), secondPage.Next, second.Body.String())
	}
	for _, path := range []string{"/migrations/failed?cursor=-1", "/migrations/failed?cursor=one", "/migrations/failed?cursor=1&cursor=2"} {
		if response := adminMigrationRequest(t, admin, http.MethodGet, path, nil); response.Code != http.StatusBadRequest {
			t.Fatalf("%s status = %d", path, response.Code)
		}
	}

	scheduled := adminMigrationRequest(t, admin, http.MethodPost, "/migrations/migrate/fleet", nil)
	if scheduled.Code != http.StatusOK || !strings.Contains(scheduled.Body.String(), "Migrations scheduled") {
		t.Fatalf("migrate fleet = %d %s", scheduled.Code, scheduled.Body.String())
	}
	var jobs int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select count(*)::int
from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref' like $2 and state='created'`,
			queue.TenantMigrationQueueName, prefix+"%").Scan(&jobs)
	}); err != nil {
		t.Fatal(err)
	}
	if jobs != 52 {
		t.Fatalf("scheduled jobs = %d, want 52", jobs)
	}

	targetTenant := fmt.Sprintf("%s%02d", prefix, 51)
	otherTenant := fmt.Sprintf("%s%02d", prefix, 50)
	oldCreatedID := uuid.New()
	badVersionCreatedID := uuid.New()
	oldActiveID := uuid.New()
	badVersionActiveID := uuid.New()
	migrationPayload := func(tenant, payloadVersion, target string) string {
		t.Helper()
		raw, err := json.Marshal(map[string]any{
			"$version":      payloadVersion,
			"tenantId":      tenant,
			"upToMigration": target,
			"tenant":        map[string]string{"ref": tenant, "host": ""},
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		for _, job := range []struct {
			id      uuid.UUID
			tenant  string
			version string
			target  string
			state   string
		}{
			{id: oldCreatedID, tenant: targetTenant, version: queue.TenantMigrationPayloadVersion, target: "go-storage-bootstrap-v10", state: "created"},
			{id: badVersionCreatedID, tenant: targetTenant, version: "v0", target: database.CurrentBootstrapVersion, state: "created"},
			{id: oldActiveID, tenant: otherTenant, version: queue.TenantMigrationPayloadVersion, target: "go-storage-bootstrap-v10", state: "active"},
			{id: badVersionActiveID, tenant: otherTenant, version: "v0", target: database.CurrentBootstrapVersion, state: "active"},
		} {
			if _, err := tx.Exec(t.Context(), `insert into pgboss_v10.job(id,name,data,state,policy,singleton_key)
values($1,$2,$3::jsonb,$4::pgboss_v10.job_state,'exactly_once',$5)`, job.id,
				queue.TenantMigrationQueueName, migrationPayload(job.tenant, job.version, job.target), job.state,
				"generation-fence-"+job.id.String()); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	progress := adminMigrationRequest(t, admin, http.MethodGet, "/migrations/progress", nil)
	var progressBody struct {
		Remaining int64 `json:"remaining"`
	}
	if err := json.Unmarshal(progress.Body.Bytes(), &progressBody); err != nil {
		t.Fatal(err)
	}
	var databaseRemaining int64
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select count(*) from pgboss_v10.job
where name=$1 and state in ('created','retry','active')
  and data->>'$version'=$2 and data->>'upToMigration'=$3`, queue.TenantMigrationQueueName,
			queue.TenantMigrationPayloadVersion, database.CurrentBootstrapVersion).Scan(&databaseRemaining)
	}); err != nil {
		t.Fatal(err)
	}
	if progress.Code != http.StatusOK || progressBody.Remaining != databaseRemaining || progressBody.Remaining < 52 {
		t.Fatalf("migration progress = %d %+v, database=%d", progress.Code, progressBody, databaseRemaining)
	}
	var currentActiveID string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
update pgboss_v10.job
set state='active',started_on=now()
where name=$1 and id=(
  select id from pgboss_v10.job
  where name=$1 and data->'tenant'->>'ref' like $2 and state='created'
    and data->'tenant'->>'ref'<>$3
    and data->>'$version'=$4 and data->>'upToMigration'=$5
  order by created_on limit 1
) returning id::text`, queue.TenantMigrationQueueName, prefix+"%", targetTenant,
			queue.TenantMigrationPayloadVersion, database.CurrentBootstrapVersion).Scan(&currentActiveID)
	}); err != nil {
		t.Fatal(err)
	}
	active := adminMigrationRequest(t, admin, http.MethodGet, "/migrations/active", nil)
	if active.Code != http.StatusOK || !strings.Contains(active.Body.String(), currentActiveID) || !strings.Contains(active.Body.String(), `"retry_limit"`) {
		t.Fatalf("active migrations = %d %s", active.Code, active.Body.String())
	}
	if strings.Contains(active.Body.String(), oldActiveID.String()) || strings.Contains(active.Body.String(), badVersionActiveID.String()) {
		t.Fatalf("active migrations exposed another generation: %s", active.Body.String())
	}
	completed := adminMigrationRequest(t, admin, http.MethodDelete, "/migrations/active", nil)
	if completed.Code != http.StatusOK || strings.TrimSpace(completed.Body.String()) != "1" {
		t.Fatalf("complete active = %d %s", completed.Code, completed.Body.String())
	}
	var mismatchedActive int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job
where name=$1 and id in ($2,$3) and state='active'`, queue.TenantMigrationQueueName,
			oldActiveID, badVersionActiveID).Scan(&mismatchedActive)
	}); err != nil {
		t.Fatal(err)
	}
	if mismatchedActive != 2 {
		t.Fatalf("active deletion changed %d mismatched jobs, want both preserved", 2-mismatchedActive)
	}

	var currentTargetJobID string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select id::text from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2 and state='created'
  and data->>'$version'=$3 and data->>'upToMigration'=$4`, queue.TenantMigrationQueueName,
			targetTenant, queue.TenantMigrationPayloadVersion, database.CurrentBootstrapVersion).Scan(&currentTargetJobID)
	}); err != nil {
		t.Fatal(err)
	}
	tenantJobsPath := "/tenants/" + targetTenant + "/migrations/jobs"
	tenantJobs := adminMigrationRequest(t, admin, http.MethodGet, tenantJobsPath, nil)
	if tenantJobs.Code != http.StatusOK || !strings.Contains(tenantJobs.Body.String(), currentTargetJobID) {
		t.Fatalf("tenant migration jobs = %d %s", tenantJobs.Code, tenantJobs.Body.String())
	}
	if strings.Contains(tenantJobs.Body.String(), oldCreatedID.String()) || strings.Contains(tenantJobs.Body.String(), badVersionCreatedID.String()) {
		t.Fatalf("tenant migration jobs exposed another generation: %s", tenantJobs.Body.String())
	}
	deleted := adminMigrationRequest(t, admin, http.MethodDelete, tenantJobsPath, nil)
	if deleted.Code != http.StatusOK || strings.TrimSpace(deleted.Body.String()) != "1" {
		t.Fatalf("delete tenant migration jobs = %d %s", deleted.Code, deleted.Body.String())
	}
	var mismatchedCreated int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from pgboss_v10.job
where name=$1 and id in ($2,$3) and state='created'`, queue.TenantMigrationQueueName,
			oldCreatedID, badVersionCreatedID).Scan(&mismatchedCreated)
	}); err != nil {
		t.Fatal(err)
	}
	if mismatchedCreated != 2 {
		t.Fatalf("tenant deletion changed %d mismatched jobs, want both preserved", 2-mismatchedCreated)
	}

	disabled := NewAdmin(config.Config{MultiTenant: true, AdminAPIKeys: []string{"admin-key"}}, storage.New(db, nil, "default"))
	for _, request := range []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/migrations/failed"},
		{http.MethodGet, "/migrations/active"},
		{http.MethodDelete, "/migrations/active"},
		{http.MethodGet, "/migrations/progress"},
		{http.MethodPost, "/migrations/migrate/fleet"},
		{http.MethodPost, "/migrations/reset/fleet"},
	} {
		response := adminMigrationRequest(t, disabled, request.method, request.path, bytes.NewBufferString(`{"untilMigration":"`+database.CurrentBootstrapVersion+`"}`))
		if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "Queue is not enabled") {
			t.Fatalf("disabled %s %s = %d %s", request.method, request.path, response.Code, response.Body.String())
		}
	}
}

func TestAdminOnRequestFleetSurfacesPreviousGenerationSingletonIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	const tenantID = "admin-on-request-generation-blocker"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.tenants
(id,anon_key,database_url,jwt_secret,service_key)
values($1,'anon','database','jwt','service')`, tenantID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		MultiTenant:          true,
		PGQueueEnabled:       true,
		PGQueueRetryLimit:    0,
		DBMigrationStrategy:  "on_request",
		DBMigrationBatchSize: 10,
		AdminAPIKeys:         []string{"admin-key"},
	}
	q := queue.New(db, cfg)
	if err := q.EnqueueTenantMigration(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("seed migration singleton: %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `update pgboss_v10.job
set data=jsonb_set(data,'{upToMigration}',to_jsonb('go-storage-bootstrap-v10'::text),false)
where name=$1 and singleton_key=$2 and state='created'`, queue.TenantMigrationQueueName, "migrations_"+tenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("mutated previous-generation singleton jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	admin := NewAdmin(cfg, storage.New(db, nil, "default"))
	blocked := adminMigrationRequest(t, admin, http.MethodPost, "/migrations/migrate/fleet", nil)
	if blocked.Code != http.StatusConflict || !strings.Contains(blocked.Body.String(), tenantID) ||
		!strings.Contains(blocked.Body.String(), "incompatible active job") {
		t.Fatalf("blocked migrate fleet = %d %s", blocked.Code, blocked.Body.String())
	}
	var oldJobs, currentJobs int
	readJobs := func() {
		t.Helper()
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select
  count(*) filter(where data->>'upToMigration'='go-storage-bootstrap-v10')::int,
  count(*) filter(where data->>'upToMigration'=$3)::int
from pgboss_v10.job
where name=$1 and singleton_key=$2 and state in ('created','retry','active')`,
				queue.TenantMigrationQueueName, "migrations_"+tenantID, database.CurrentBootstrapVersion).Scan(&oldJobs, &currentJobs)
		}); err != nil {
			t.Fatal(err)
		}
	}
	readJobs()
	if oldJobs != 1 || currentJobs != 0 {
		t.Fatalf("jobs behind blocker old/current = %d/%d, want 1/0", oldJobs, currentJobs)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `update pgboss_v10.job
set state='failed',completed_on=now()
where name=$1 and singleton_key=$2 and state='created'`, queue.TenantMigrationQueueName, "migrations_"+tenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("released previous-generation singleton jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	retried := adminMigrationRequest(t, admin, http.MethodPost, "/migrations/migrate/fleet", nil)
	if retried.Code != http.StatusOK || !strings.Contains(retried.Body.String(), "Migrations scheduled") {
		t.Fatalf("retried migrate fleet = %d %s", retried.Code, retried.Body.String())
	}
	readJobs()
	if oldJobs != 0 || currentJobs != 1 {
		t.Fatalf("jobs after blocker release old/current = %d/%d, want 0/1", oldJobs, currentJobs)
	}
}

func TestAdminResetFleetSurfacesPreviousGenerationSingletonIntegration(t *testing.T) {
	db, _ := newDisposableAdminDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	const tenantID = "admin-reset-generation-blocker"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into public.tenants
(id,anon_key,database_url,jwt_secret,service_key)
values($1,'anon','database','jwt','service')`, tenantID)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		MultiTenant:          true,
		PGQueueEnabled:       true,
		PGQueueRetryLimit:    0,
		DBMigrationStrategy:  "on_request",
		DBMigrationBatchSize: 10,
		AdminAPIKeys:         []string{"admin-key"},
	}
	q := queue.New(db, cfg)
	if err := q.EnqueueTenantMigrationReset(t.Context(), tenantID, database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("seed reset singleton: %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `update pgboss_v10.job
set data=jsonb_set(data-'$version','{untilMigration}',to_jsonb('go-storage-bootstrap-v10'::text),false)
where name=$1 and singleton_key=$2 and state='created'`, queue.TenantMigrationResetQueueName, tenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("mutated previous-generation reset jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}

	admin := NewAdmin(cfg, storage.New(db, nil, "default"))
	resetBody := func() *bytes.Buffer {
		return bytes.NewBufferString(`{"untilMigration":"` + database.CurrentBootstrapVersion + `"}`)
	}
	blocked := adminMigrationRequest(t, admin, http.MethodPost, "/migrations/reset/fleet", resetBody())
	if blocked.Code != http.StatusConflict || !strings.Contains(blocked.Body.String(), tenantID) ||
		!strings.Contains(blocked.Body.String(), "incompatible active job") {
		t.Fatalf("blocked reset fleet = %d %s", blocked.Code, blocked.Body.String())
	}
	var oldJobs, currentJobs int
	readJobs := func() {
		t.Helper()
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select
  count(*) filter(where coalesce(data->>'$version','')<>$3 or data->>'untilMigration'<>$4)::int,
  count(*) filter(where data->>'$version'=$3 and data->>'untilMigration'=$4)::int
from pgboss_v10.job
where name=$1 and singleton_key=$2 and state in ('created','retry','active')`,
				queue.TenantMigrationResetQueueName, tenantID, queue.TenantMigrationPayloadVersion,
				database.CurrentBootstrapVersion).Scan(&oldJobs, &currentJobs)
		}); err != nil {
			t.Fatal(err)
		}
	}
	readJobs()
	if oldJobs != 1 || currentJobs != 0 {
		t.Fatalf("reset jobs behind blocker old/current = %d/%d, want 1/0", oldJobs, currentJobs)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		tag, err := tx.Exec(t.Context(), `update pgboss_v10.job
set state='failed',completed_on=now()
where name=$1 and singleton_key=$2 and state='created'`, queue.TenantMigrationResetQueueName, tenantID)
		if err == nil && tag.RowsAffected() != 1 {
			return fmt.Errorf("released previous-generation reset jobs = %d, want 1", tag.RowsAffected())
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	retried := adminMigrationRequest(t, admin, http.MethodPost, "/migrations/reset/fleet", resetBody())
	if retried.Code != http.StatusOK || !strings.Contains(retried.Body.String(), "Migrations scheduled") {
		t.Fatalf("retried reset fleet = %d %s", retried.Code, retried.Body.String())
	}
	readJobs()
	if oldJobs != 0 || currentJobs != 1 {
		t.Fatalf("reset jobs after blocker release old/current = %d/%d, want 0/1", oldJobs, currentJobs)
	}
}

func adminMigrationRequest(t *testing.T, server *Server, method, path string, body *bytes.Buffer) *httptest.ResponseRecorder {
	t.Helper()
	var request *http.Request
	if body == nil {
		request = httptest.NewRequest(method, path, nil)
	} else {
		request = httptest.NewRequest(method, path, body)
	}
	request.Header.Set("apikey", "admin-key")
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}
