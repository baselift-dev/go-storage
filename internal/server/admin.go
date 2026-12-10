package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/controlplane"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/jwks"
	"github.com/zhangjunzhao/go-storage/internal/queue"
)

const (
	adminMigrationVersion  = database.CurrentBootstrapVersion
	adminMigrationJobLimit = 2000
	adminFailedPageSize    = 50
	adminS3CredentialLimit = 50
)

var (
	errAdminS3CredentialLimit          = errors.New("maximum S3 credential limit reached")
	errAdminMigrationGenerationBlocked = errors.New("current tenant migration is blocked by an incompatible active job")
)

type adminS3CredentialCreateResponse struct {
	ID          string `json:"id"`
	AccessKey   string `json:"access_key"`
	SecretKey   string `json:"secret_key"`
	Description string `json:"description"`
}

type adminS3CredentialListItem struct {
	ID          string `json:"id"`
	Description string `json:"description"`
	AccessKey   string `json:"access_key"`
	CreatedAt   string `json:"created_at"`
}

// handleAdmin is intentionally separate from the data API. The control plane
// accepts only configured API keys and persists tenant registration state; it
// never treats an end-user JWT as an administrative credential.
func (s *Server) handleAdmin(w http.ResponseWriter, r *http.Request) {
	if !s.validAdminKey(r.Header.Get("apikey")) {
		s.writeError(w, http.StatusUnauthorized, "401", "Unauthorized", "Invalid API key")
		return
	}
	if r.URL.Path == "/tenants" && r.Method == http.MethodGet {
		var tenantIDs []string
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			rows, err := tx.Query(r.Context(), "select id from public.tenants order by id")
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var id string
				if err := rows.Scan(&id); err != nil {
					return err
				}
				tenantIDs = append(tenantIDs, id)
			}
			return rows.Err()
		})
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		tenants := make([]map[string]any, 0, len(tenantIDs))
		for _, id := range tenantIDs {
			tenant, err := controlplane.LoadTenant(r.Context(), s.service.Database(), s.config.EncryptionKey, id)
			if err != nil {
				s.writeError(w, 500, "500", "InternalError", err.Error())
				return
			}
			tenants = append(tenants, nativeTenantResponse(
				tenant,
				true,
				s.config.AdminReturnSensitiveData,
				s.config.IcebergEnabled,
				s.config.VectorEnabled,
			))
		}
		s.writeJSON(w, 200, tenants)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/s3/") && strings.HasSuffix(r.URL.Path, "/credentials") {
		tenant := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/s3/"), "/credentials")
		if tenant != "" && !strings.Contains(tenant, "/") {
			s.handleAdminS3Credentials(w, r, tenant)
			return
		}
	}
	if r.URL.Path == "/tenants/jwks/generate-all-missing" {
		s.handleAdminGenerateMissingJWKs(w, r)
		return
	}
	if r.URL.Path == "/metrics/config" {
		s.handleAdminMetricsConfig(w, r)
		return
	}
	if r.URL.Path == "/migrations/failed" {
		s.handleAdminFailedMigrations(w, r)
		return
	}
	if r.URL.Path == "/migrations/migrate/fleet" {
		s.handleAdminMigrateFleet(w, r)
		return
	}
	if r.URL.Path == "/migrations/active" {
		s.handleAdminActiveMigrations(w, r)
		return
	}
	if r.URL.Path == "/migrations/progress" {
		s.handleAdminMigrationProgress(w, r)
		return
	}
	if r.URL.Path == "/migrations/reset/fleet" {
		s.handleAdminResetFleet(w, r)
		return
	}
	if r.URL.Path == "/queue/move" {
		s.handleAdminQueueMove(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/tenants/") && strings.Contains(r.URL.Path, "/jwks") {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/tenants/"), "/")
		if len(parts) >= 2 && parts[1] == "jwks" {
			s.handleAdminJWK(w, r, parts[0], parts[2:])
			return
		}
	}
	if strings.HasPrefix(r.URL.Path, "/tenants/") {
		id := strings.TrimPrefix(r.URL.Path, "/tenants/")
		if parts := strings.Split(id, "/"); len(parts) > 1 {
			s.handleAdminTenantNested(w, r, parts)
			return
		}
		if id != "" && !strings.Contains(id, "/") {
			s.handleAdminTenant(w, r, id)
			return
		}
	}
	s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
}

func (s *Server) handleAdminMetricsConfig(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		metrics, err := s.adminMetrics(r.Context())
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, map[string]any{"metrics": metrics})
	case http.MethodPut:
		var body struct {
			Metrics []struct {
				Name    string `json:"name"`
				Enabled bool   `json:"enabled"`
			} `json:"metrics"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || len(body.Metrics) == 0 {
			s.writeError(w, 400, "400", "BadRequest", "Invalid metrics configuration")
			return
		}
		changes := make(map[string]bool, len(body.Metrics))
		for _, metric := range body.Metrics {
			name := strings.TrimSpace(metric.Name)
			if name == "" {
				s.writeError(w, 400, "400", "BadRequest", "Invalid metrics configuration")
				return
			}
			// Native ignores names that are not present in its in-process metric
			// registry. Retain that behavior instead of persisting arbitrary rows.
			if name == legacyHTTPMetricsConfigName {
				for _, definition := range httpMetricDefinitions {
					changes[definition.name] = metric.Enabled
				}
			} else if isHTTPMetricDefinition(name) {
				changes[name] = metric.Enabled
			}
		}
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			for name, enabled := range changes {
				if _, e := tx.Exec(r.Context(), "insert into storage.admin_metrics_config(name,enabled) values($1,$2) on conflict(name) do update set enabled=excluded.enabled,updated_at=now()", name, enabled); e != nil {
					return e
				}
			}
			if len(changes) != 0 {
				_, err := tx.Exec(r.Context(), "delete from storage.admin_metrics_config where name=$1", legacyHTTPMetricsConfigName)
				return err
			}
			return nil
		})
		if err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid metrics configuration")
			return
		}
		processHTTPMetricControls.apply(changes)
		metrics, err := s.adminMetrics(r.Context())
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, map[string]any{"metrics": metrics})
	default:
		s.writeError(w, 404, "404", "not_found", "Route not found")
	}
}

func (s *Server) loadHTTPMetricSettings(ctx context.Context) (map[string]bool, error) {
	settings := make(map[string]bool, len(httpMetricDefinitions))
	seen := make(map[string]bool, len(httpMetricDefinitions))
	for _, definition := range httpMetricDefinitions {
		settings[definition.name] = true
	}
	var legacyEnabled *bool
	err := s.service.Database().Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
select name,enabled
from storage.admin_metrics_config
where name in ($1,$2,$3)`,
			httpMetricDefinitions[0].name, httpMetricDefinitions[1].name, legacyHTTPMetricsConfigName)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			var enabled bool
			if err := rows.Scan(&name, &enabled); err != nil {
				return err
			}
			if name == legacyHTTPMetricsConfigName {
				value := enabled
				legacyEnabled = &value
				continue
			}
			if isHTTPMetricDefinition(name) {
				settings[name] = enabled
				seen[name] = true
			}
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	if legacyEnabled != nil {
		for _, definition := range httpMetricDefinitions {
			if !seen[definition.name] {
				settings[definition.name] = *legacyEnabled
			}
		}
	}
	processHTTPMetricControls.apply(settings)
	return settings, nil
}

func (s *Server) adminMetrics(ctx context.Context) ([]map[string]any, error) {
	settings, err := s.loadHTTPMetricSettings(ctx)
	if err != nil {
		return nil, err
	}
	metrics := make([]map[string]any, 0, len(httpMetricDefinitions))
	for _, definition := range httpMetricDefinitions {
		metrics = append(metrics, map[string]any{
			"name": definition.name, "type": definition.metricType, "enabled": settings[definition.name],
		})
	}
	return metrics, nil
}

func (s *Server) handleAdminFailedMigrations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Queue is not enabled"})
		return
	}
	var cursor int64
	if values, exists := r.URL.Query()["cursor"]; exists {
		if len(values) != 1 {
			s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Invalid cursor"})
			return
		}
		if values[0] != "" {
			parsed, err := strconv.ParseInt(values[0], 10, 64)
			if err != nil || parsed < 0 {
				s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Invalid cursor"})
				return
			}
			cursor = parsed
		}
	}
	data := []map[string]any{}
	err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
select id,cursor_id
from public.tenants
where migrations_status='FAILED' and cursor_id>$1
order by cursor_id asc
limit $2`, cursor, adminFailedPageSize)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenantID string
			var cursorID int64
			if err := rows.Scan(&tenantID, &cursorID); err != nil {
				return err
			}
			data = append(data, map[string]any{"id": tenantID, "cursor_id": cursorID})
		}
		return rows.Err()
	})
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	var nextCursor any
	if len(data) > 0 {
		nextCursor = data[len(data)-1]["cursor_id"]
	}
	s.writeJSON(w, 200, map[string]any{"next_cursor_id": nextCursor, "data": data})
}

func (s *Server) handleAdminActiveMigrations(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodDelete {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Queue is not enabled"})
		return
	}
	if r.Method == http.MethodDelete {
		var completed int64
		err := s.queueDatabase().Super(r.Context(), func(tx pgx.Tx) error {
			tag, err := tx.Exec(r.Context(), `
with jobs_to_update as (
  select name,id
  from pgboss_v10.job
  where state='active' and name=$1
    and data->>'$version'=$2 and data->>'upToMigration'=$3
  order by created_on desc
  limit $4
  for update skip locked
)
update pgboss_v10.job j
set state='completed'
from jobs_to_update selected
where j.name=selected.name and j.id=selected.id and j.state='active'`,
				queue.TenantMigrationQueueName, queue.TenantMigrationPayloadVersion,
				adminMigrationVersion, adminMigrationJobLimit)
			completed = tag.RowsAffected()
			return err
		})
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, http.StatusOK, completed)
		return
	}
	jobs := []map[string]any{}
	err := s.queueDatabase().Super(r.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
select to_jsonb(j)
from pgboss_v10.job j
where state='active' and name=$1
  and data->>'$version'=$2 and data->>'upToMigration'=$3
order by created_on desc
limit $4`, queue.TenantMigrationQueueName, queue.TenantMigrationPayloadVersion,
			adminMigrationVersion, adminMigrationJobLimit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			var job map[string]any
			if err := json.Unmarshal(raw, &job); err != nil {
				return err
			}
			jobs = append(jobs, job)
		}
		return rows.Err()
	})
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	s.writeJSON(w, 200, jobs)
}

func (s *Server) handleAdminMigrateFleet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Queue is not enabled"})
		return
	}
	if err := s.enqueueAdminMigrationFleet(r.Context()); err != nil {
		if errors.Is(err, errAdminMigrationGenerationBlocked) {
			s.writeError(w, http.StatusConflict, "409", "Conflict", err.Error())
			return
		}
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]string{"message": "Migrations scheduled"})
}

func (s *Server) enqueueAdminMigrationFleet(ctx context.Context) error {
	limit := s.config.DBMigrationBatchSize
	if limit < 1 {
		limit = 200
	}
	q := s.controlQueue(s.config)
	var cursorID int64
	var cursorTenantID string
	for {
		type tenantCursor struct {
			id     string
			cursor int64
		}
		page := []tenantCursor{}
		err := s.service.Database().Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
select id,cursor_id
from public.tenants
where (cursor_id>$1 or (cursor_id=$1 and id>$2))
  and (coalesce(migrations_version,'')<>$3 or coalesce(migrations_status,'')<>'COMPLETED')
order by cursor_id,id
limit $4`, cursorID, cursorTenantID, adminMigrationVersion, limit)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var item tenantCursor
				if err := rows.Scan(&item.id, &item.cursor); err != nil {
					return err
				}
				page = append(page, item)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		if len(page) == 0 {
			return nil
		}
		for _, tenant := range page {
			result, err := q.EnqueueTenantMigrationWithResult(ctx, tenant.id, adminMigrationVersion)
			if err != nil {
				return err
			}
			if result == queue.TenantMigrationEnqueueBlocked {
				return fmt.Errorf("%w for tenant %q", errAdminMigrationGenerationBlocked, tenant.id)
			}
		}
		cursorID = page[len(page)-1].cursor
		cursorTenantID = page[len(page)-1].id
	}
}

func (s *Server) handleAdminMigrationProgress(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Queue is not enabled"})
		return
	}
	var remaining int64
	err := s.queueDatabase().Super(r.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(r.Context(), `
select count(*)
from pgboss_v10.job
where name=$1 and state in ('created','retry','active')
  and data->>'$version'=$2 and data->>'upToMigration'=$3`,
			queue.TenantMigrationQueueName, queue.TenantMigrationPayloadVersion, adminMigrationVersion).Scan(&remaining)
	})
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]any{"remaining": remaining})
}

func (s *Server) handleAdminResetFleet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Queue is not enabled"})
		return
	}
	var body struct {
		UntilMigration             string  `json:"untilMigration"`
		MarkCompletedTillMigration *string `json:"markCompletedTillMigration"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || body.UntilMigration != adminMigrationVersion {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Invalid migration"})
		return
	}
	if body.MarkCompletedTillMigration != nil {
		s.writeJSON(w, http.StatusBadRequest, map[string]string{"message": "Unsupported migration range"})
		return
	}
	tenants := []string{}
	err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), "select id from public.tenants order by id")
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenant string
			if err := rows.Scan(&tenant); err != nil {
				return err
			}
			tenants = append(tenants, tenant)
		}
		return rows.Err()
	})
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	q := s.controlQueue(s.config)
	for _, tenant := range tenants {
		result, err := q.EnqueueTenantMigrationResetWithResult(r.Context(), tenant, body.UntilMigration)
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		if result == queue.TenantMigrationEnqueueBlocked {
			err := fmt.Errorf("%w for tenant %q", errAdminMigrationGenerationBlocked, tenant)
			s.writeError(w, http.StatusConflict, "409", "Conflict", err.Error())
			return
		}
	}
	s.writeJSON(w, 200, map[string]any{"message": "Migrations scheduled"})
}

func (s *Server) handleAdminQueueMove(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	var body struct {
		FromQueue                   string `json:"fromQueue"`
		ToQueue                     string `json:"toQueue"`
		From                        string `json:"from"`
		To                          string `json:"to"`
		DeleteJobsFromOriginalQueue bool   `json:"deleteJobsFromOriginalQueue"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		s.writeError(w, 400, "400", "BadRequest", "fromQueue and toQueue are required")
		return
	}
	if body.FromQueue == "" {
		body.FromQueue = body.From
	}
	if body.ToQueue == "" {
		body.ToQueue = body.To
	}
	if body.FromQueue == "" || body.ToQueue == "" {
		s.writeError(w, 400, "400", "BadRequest", "fromQueue and toQueue are required")
		return
	}
	if !s.config.PGQueueEnabled {
		s.writeJSON(w, 400, map[string]string{"message": "Queue is not enabled"})
		return
	}
	err := s.controlQueue(s.config).EnqueueMoveJobs(r.Context(), body.FromQueue, body.ToQueue, body.DeleteJobsFromOriginalQueue)
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	s.writeJSON(w, 200, map[string]string{"message": "Move jobs scheduled"})
}

func (s *Server) handleAdminTenantNested(w http.ResponseWriter, r *http.Request, parts []string) {
	if len(parts) >= 2 && parts[1] == "migrations" {
		s.handleAdminTenantMigrations(w, r, parts[0], parts[2:])
		return
	}
	if len(parts) == 2 && parts[1] == "health" {
		s.handleAdminTenantHealth(w, r, parts[0])
		return
	}
	if len(parts) == 4 && parts[1] == "buckets" && parts[3] == "orphan-objects" {
		s.handleAdminOrphans(w, r, parts[0], parts[2])
		return
	}
	s.writeError(w, 404, "404", "not_found", "Route not found")
}

func (s *Server) adminTenantExists(r *http.Request, tenant string) (bool, error) {
	var exists bool
	err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(r.Context(), "select exists(select 1 from public.tenants where id=$1)", tenant).Scan(&exists)
	})
	return exists, err
}

func (s *Server) adminTenantDatabaseURL(r *http.Request, tenant string) (string, error) {
	return s.adminTenantDatabaseURLContext(r.Context(), tenant)
}

func (s *Server) adminTenantDatabaseURLContext(ctx context.Context, tenant string) (string, error) {
	return controlplane.LoadDatabaseURL(ctx, s.service.Database(), s.config.EncryptionKey, tenant)
}

func (s *Server) migrateTenantNow(ctx context.Context, tenant string) error {
	bootstrapOptions, err := controlplane.LoadTenantBootstrapOptions(ctx, s.service.Database(), s.config.EncryptionKey, tenant)
	if err != nil {
		return err
	}
	targets, err := controlplane.LoadDatabaseTargets(ctx, s.service.Database(), s.config.EncryptionKey, tenant)
	if err != nil || targets.MigrationURL == "" {
		if err != nil {
			return err
		}
		return errors.New("tenant database is not configured")
	}
	tenantDB, err := database.Open(ctx, targets.MigrationURL)
	if err != nil {
		return err
	}
	defer tenantDB.Close()
	if err := controlplane.BootstrapTenantDatabase(ctx, tenantDB, s.config, controlplane.TenantBootstrapOptions{
		TenantID:      tenant,
		VectorEnabled: s.config.VectorEnabled || bootstrapOptions.VectorEnabled,
	}); err != nil {
		return err
	}
	runtimeDB := tenantDB
	if targets.RuntimeURL != targets.MigrationURL {
		runtimeDB, err = database.Open(ctx, targets.RuntimeURL)
		if err != nil {
			return fmt.Errorf("open tenant runtime database: %w", err)
		}
		defer runtimeDB.Close()
	}
	if err := controlplane.VerifySameStorageDatabase(ctx, tenantDB, runtimeDB); err != nil {
		return err
	}
	return s.setTenantMigrationState(ctx, tenant, "COMPLETED")
}

func (s *Server) setTenantMigrationState(ctx context.Context, tenant, status string) error {
	return s.setTenantMigrationStateWithReset(ctx, tenant, status, false)
}

func (s *Server) setTenantMigrationResetState(ctx context.Context, tenant, status string) error {
	return s.setTenantMigrationStateWithReset(ctx, tenant, status, true)
}

func (s *Server) setTenantMigrationStateWithReset(ctx context.Context, tenant, status string, reset bool) error {
	return s.service.Database().Super(ctx, func(tx pgx.Tx) error {
		resetGeneration := ""
		if reset {
			resetGeneration = adminMigrationVersion
		}
		if _, err := tx.Exec(ctx, `select
set_config('go_storage.tenant_migration_generation',$1,true),
set_config('go_storage.tenant_migration_reset',$2,true)`, adminMigrationVersion, resetGeneration); err != nil {
			return err
		}
		var storedVersion, storedStatus, storedTarget string
		err := tx.QueryRow(ctx, `update public.tenants
set migrations_version=case when $3='COMPLETED' then $2 else migrations_version end,
    migrations_status=$3
where id=$1
returning coalesce(migrations_version,''),coalesce(migrations_status,''),migrations_target_version`,
			tenant, adminMigrationVersion, status).Scan(&storedVersion, &storedStatus, &storedTarget)
		if err != nil {
			return err
		}
		if storedStatus != status || storedTarget != adminMigrationVersion ||
			(status == "COMPLETED" && storedVersion != adminMigrationVersion) {
			return fmt.Errorf("tenant migration state write was rejected: stored version=%q status=%q target=%q",
				storedVersion, storedStatus, storedTarget)
		}
		return nil
	})
}

func (s *Server) tenantMigrationCurrent(ctx context.Context, tenant string) bool {
	var version, status string
	err := s.service.Database().Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "select coalesce(migrations_version,''),coalesce(migrations_status,'') from public.tenants where id=$1", tenant).Scan(&version, &status)
	})
	return err == nil && version == adminMigrationVersion && status == "COMPLETED"
}

// migrateTenantOrQueue keeps Admin writes responsive: it first tries the
// bootstrap migration synchronously, then records and schedules a durable
// retry when a tenant database is temporarily unavailable.
func (s *Server) migrateTenantOrQueue(ctx context.Context, tenant string) {
	if err := s.migrateTenantNow(ctx, tenant); err == nil {
		return
	}
	_ = s.setTenantMigrationResetState(ctx, tenant, "FAILED")
	if s.config.PGQueueEnabled {
		result, err := s.controlQueue(s.config).EnqueueTenantMigrationWithResult(ctx, tenant, adminMigrationVersion)
		if err == nil && result != queue.TenantMigrationEnqueueBlocked {
			_ = s.setTenantMigrationResetState(ctx, tenant, "PENDING")
		}
	}
}

func (s *Server) notifyTenantChange(ctx context.Context, tenant string) {
	// Request routing re-reads tenant configuration, so a notification failure
	// cannot serve stale authorization; it only delays idle pool reclamation.
	payload, err := json.Marshal(tenant)
	if err == nil {
		_ = s.service.Database().Notify(ctx, tenantUpdateChannel, string(payload))
	}
}

func (s *Server) handleAdminTenantHealth(w http.ResponseWriter, r *http.Request, tenant string) {
	if r.Method != http.MethodGet {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	exists, err := s.adminTenantExists(r, tenant)
	if err != nil || !exists {
		s.writeError(w, 404, "404", "NotFound", "Tenant not found")
		return
	}
	targets, err := controlplane.LoadDatabaseTargets(r.Context(), s.service.Database(), s.config.EncryptionKey, tenant)
	if err != nil || targets.RuntimeURL == "" {
		s.writeJSON(w, 200, map[string]any{"healthy": false})
		return
	}
	healthCtx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	runtimeDB, err := database.Open(healthCtx, targets.RuntimeURL)
	if err == nil {
		defer runtimeDB.Close()
		migrationDB := runtimeDB
		if targets.MigrationURL != targets.RuntimeURL {
			migrationDB, err = database.Open(healthCtx, targets.MigrationURL)
			if err == nil {
				defer migrationDB.Close()
			}
		}
		if err == nil {
			err = controlplane.VerifySameStorageDatabase(healthCtx, migrationDB, runtimeDB)
		}
	}
	s.writeJSON(w, 200, map[string]any{"healthy": err == nil})
}

func (s *Server) handleAdminTenantMigrations(w http.ResponseWriter, r *http.Request, tenant string, rest []string) {
	exists, err := s.adminTenantExists(r, tenant)
	if err != nil || !exists {
		s.writeError(w, 404, "404", "NotFound", "Tenant not found")
		return
	}
	if len(rest) == 1 && rest[0] == "jobs" && (r.Method == http.MethodGet || r.Method == http.MethodDelete) {
		if !s.config.PGQueueEnabled {
			s.writeJSON(w, 400, map[string]any{"message": "Queue is not enabled"})
			return
		}
		if r.Method == http.MethodDelete {
			var deleted int64
			err := s.queueDatabase().Super(r.Context(), func(tx pgx.Tx) error {
				tag, err := tx.Exec(r.Context(), `delete from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2 and state in ('created','retry')
  and data->>'$version'=$3 and data->>'upToMigration'=$4`,
					queue.TenantMigrationQueueName, tenant, queue.TenantMigrationPayloadVersion, adminMigrationVersion)
				deleted = tag.RowsAffected()
				return err
			})
			if err != nil {
				s.writeError(w, 500, "500", "InternalError", err.Error())
				return
			}
			s.writeJSON(w, 200, deleted)
			return
		}
		jobs := []map[string]any{}
		err := s.queueDatabase().Super(r.Context(), func(tx pgx.Tx) error {
			rows, err := tx.Query(r.Context(), `select id::text,state::text,retry_count,created_on
from pgboss_v10.job
where name=$1 and data->'tenant'->>'ref'=$2
  and data->>'$version'=$3 and data->>'upToMigration'=$4
order by created_on`, queue.TenantMigrationQueueName, tenant,
				queue.TenantMigrationPayloadVersion, adminMigrationVersion)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var id, state string
				var retries int
				var created time.Time
				if err := rows.Scan(&id, &state, &retries, &created); err != nil {
					return err
				}
				jobs = append(jobs, map[string]any{"id": id, "state": state, "retryCount": retries, "createdOn": created})
			}
			return rows.Err()
		})
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, jobs)
		return
	}
	if len(rest) == 1 && rest[0] == "reset" && r.Method == http.MethodPost {
		var body struct {
			UntilMigration string `json:"untilMigration"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || body.UntilMigration != adminMigrationVersion {
			s.writeError(w, 400, "400", "BadRequest", "Unknown migration")
			return
		}
		result, err := s.controlQueue(s.config).EnqueueTenantMigrationResetWithResult(r.Context(), tenant, body.UntilMigration)
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		if result == queue.TenantMigrationEnqueueBlocked {
			err := fmt.Errorf("%w for tenant %q", errAdminMigrationGenerationBlocked, tenant)
			s.writeError(w, http.StatusConflict, "409", "Conflict", err.Error())
			return
		}
		s.writeJSON(w, 200, map[string]any{"message": "Migrations reset", "scheduled": 1})
		return
	}
	if len(rest) == 0 && r.Method == http.MethodPost {
		if err := s.migrateTenantNow(r.Context(), tenant); err != nil {
			message := "Tenant database is not configured"
			if errors.Is(err, database.ErrUnsafeMigrationSource) {
				message = err.Error()
			}
			s.writeError(w, 400, "400", "BadRequest", message)
			return
		}
		s.writeJSON(w, 200, map[string]any{"migrated": true})
		return
	}
	if len(rest) == 0 && r.Method == http.MethodGet {
		var version, status string
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(r.Context(), "select coalesce(migrations_version,''),coalesce(migrations_status,'') from public.tenants where id=$1", tenant).Scan(&version, &status)
		})
		if err != nil && err != pgx.ErrNoRows {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, map[string]any{"isLatest": status == "COMPLETED" && version == adminMigrationVersion, "migrationsStatus": nullableString(status), "migrationsVersion": nullableString(version)})
		return
	}
	s.writeError(w, 404, "404", "not_found", "Route not found")
}

func (s *Server) handleAdminOrphans(w http.ResponseWriter, r *http.Request, tenant, bucket string) {
	exists, err := s.adminTenantExists(r, tenant)
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	if !exists {
		s.writeError(w, 404, "404", "not_found", "Tenant not found")
		return
	}
	before := time.Now().Add(-time.Hour)
	beforeExplicit := false
	keepTmpTable := false
	if value := r.URL.Query().Get("before"); value != "" {
		before, err = time.Parse(time.RFC3339, value)
		if err != nil {
			s.writeJSON(w, 400, map[string]string{"error": "Invalid date format"})
			return
		}
		beforeExplicit = true
	}
	if value := r.URL.Query().Get("keepTmpTable"); value != "" {
		keepTmpTable, err = strconv.ParseBool(value)
		if err != nil {
			s.writeJSON(w, 400, map[string]string{"error": "keepTmpTable must be a boolean"})
			return
		}
	}
	var deleteDBKeys, deleteS3Keys bool
	var tmpTable string
	if r.Method == http.MethodGet {
		// GET always builds a current physical-key snapshot.
	} else if r.Method == http.MethodDelete {
		var body struct {
			Before       string `json:"before"`
			DeleteDBKeys bool   `json:"deleteDbKeys"`
			DeleteS3Keys bool   `json:"deleteS3Keys"`
			TmpTable     string `json:"tmpTable"`
			KeepTmpTable bool   `json:"keepTmpTable"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeJSON(w, 400, map[string]string{"error": "Invalid request body"})
			return
		}
		if !body.DeleteDBKeys && !body.DeleteS3Keys {
			s.writeJSON(w, 400, map[string]string{"error": "At least one of deleteDbKeys or deleteS3Keys must be set to true"})
			return
		}
		if body.Before != "" {
			before, err = time.Parse(time.RFC3339, body.Before)
			if err != nil {
				s.writeJSON(w, 400, map[string]string{"error": "Invalid date format"})
				return
			}
			beforeExplicit = true
		}
		deleteDBKeys, deleteS3Keys = body.DeleteDBKeys, body.DeleteS3Keys
		tmpTable, keepTmpTable = body.TmpTable, body.KeepTmpTable
		if tmpTable != "" && !adminOrphanTableName.MatchString(tmpTable) {
			s.writeJSON(w, 400, map[string]string{"error": "Invalid tmpTable"})
			return
		}
	} else {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}

	scanner, err := newAdminOrphanScanner(r.Context(), s, tenant, bucket, tmpTable)
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	defer scanner.close()
	if !keepTmpTable {
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
			defer cancel()
			_ = scanner.drop(cleanupCtx)
		}()
	}

	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	var streamMu sync.Mutex
	lastStreamWrite := time.Now()
	flush := func() {
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		} else if status, ok := w.(*statusWriter); ok {
			if flusher, ok := status.ResponseWriter.(http.Flusher); ok {
				flusher.Flush()
			}
		}
	}
	writeStream := func(value any) error {
		streamMu.Lock()
		defer streamMu.Unlock()
		if err := json.NewEncoder(w).Encode(value); err != nil {
			return err
		}
		lastStreamWrite = time.Now()
		flush()
		return nil
	}
	pingDone := make(chan struct{})
	var pingWG sync.WaitGroup
	pingWG.Add(1)
	go func() {
		defer pingWG.Done()
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pingDone:
				return
			case <-r.Context().Done():
				return
			case <-ticker.C:
				streamMu.Lock()
				if time.Since(lastStreamWrite) >= 5*time.Second {
					_ = json.NewEncoder(w).Encode(map[string]string{"event": "ping"})
					lastStreamWrite = time.Now()
					flush()
				}
				streamMu.Unlock()
			}
		}
	}()
	defer func() {
		close(pingDone)
		pingWG.Wait()
	}()
	emit := func(kind string, objects []adminOrphanObject) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		return writeStream(map[string]any{"event": "data", "type": kind, "value": objects})
	}
	streamError := func(err error) {
		_ = writeStream(map[string]any{"event": "error", "error": map[string]string{
			"statusCode": "500", "code": "InternalError", "error": "InternalError", "message": err.Error(),
		}})
	}

	if tmpTable == "" {
		if err := scanner.createAndSync(r.Context(), before); err != nil {
			streamError(err)
			return
		}
	} else {
		var requiredBefore *time.Time
		if beforeExplicit {
			requiredBefore = &before
		}
		storedBefore, err := scanner.validateSnapshot(r.Context(), requiredBefore)
		if err != nil {
			streamError(err)
			return
		}
		before = storedBefore
	}

	if r.Method == http.MethodGet {
		if err := scanner.listPhysicalOrphans(r.Context(), emit); err != nil {
			streamError(err)
			return
		}
		if err := scanner.listDBOrphans(r.Context(), before, emit); err != nil {
			streamError(err)
		}
		return
	}
	if deleteDBKeys {
		if err := scanner.deleteDBOrphans(r.Context(), before, emit); err != nil {
			streamError(err)
			return
		}
	}
	if deleteS3Keys {
		if err := scanner.deletePhysicalOrphans(r.Context(), emit); err != nil {
			streamError(err)
		}
	}
}

func (s *Server) handleAdminJWK(w http.ResponseWriter, r *http.Request, tenant string, rest []string) {
	if len(rest) == 2 && rest[0] == "url-signing" && rest[1] == "roll" && r.Method == http.MethodPost {
		if err := s.controlQueue(s.config).EnqueueJWKRoll(r.Context(), tenant); err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, map[string]any{"started": true})
		return
	}
	if len(rest) == 0 && r.Method == http.MethodPost {
		var body struct {
			JWK  map[string]any `json:"jwk"`
			Kind string         `json:"kind"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || body.Kind == "" {
			s.writeError(w, 400, "400", "BadRequest", "Invalid JWK")
			return
		}
		kid, err := jwks.Add(r.Context(), s.service.Database(), tenant, body.Kind, s.config.EncryptionKey, body.JWK)
		if err != nil {
			s.writeError(w, 400, "400", "BadRequest", err.Error())
			return
		}
		s.writeJSON(w, 201, map[string]any{"kid": kid})
		return
	}
	if len(rest) == 1 && r.Method == http.MethodPut {
		var body struct {
			Active bool `json:"active"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid JWK update")
			return
		}
		err := jwks.Toggle(r.Context(), s.service.Database(), tenant, rest[0], body.Active)
		if err != nil {
			s.writeError(w, 404, "404", "NotFound", "JWK not found")
			return
		}
		s.writeJSON(w, 200, map[string]any{"result": true})
		return
	}
	s.writeError(w, 404, "404", "not_found", "Route not found")
}

// handleAdminGenerateMissingJWKs keeps the upstream trigger/status contract.
// With pg-boss enabled it schedules exactly-once jobs; otherwise the same
// Queue method generates synchronously, preserving a useful local fallback.
func (s *Server) handleAdminGenerateMissingJWKs(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		s.writeJSON(w, 200, map[string]any{"running": false, "sent": 0})
		return
	}
	if r.Method != http.MethodPost {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	tenants := []string{}
	err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(r.Context(), `
select t.id
from public.tenants t
where not exists (
  select 1 from public.tenants_jwks j
  where j.tenant_id=t.id and j.kind='storage-url-signing-key' and j.active=true
)
order by t.id`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tenant string
			if err := rows.Scan(&tenant); err != nil {
				return err
			}
			tenants = append(tenants, tenant)
		}
		return rows.Err()
	})
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", err.Error())
		return
	}
	q := s.controlQueue(s.config)
	for _, tenant := range tenants {
		if err := q.EnqueueJWKCreate(r.Context(), tenant); err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
	}
	s.writeJSON(w, 200, map[string]any{"started": true, "sent": len(tenants)})
}

func (s *Server) handleAdminS3Credentials(w http.ResponseWriter, r *http.Request, tenant string) {
	switch r.Method {
	case http.MethodPost:
		var body struct {
			Description string          `json:"description"`
			Claims      json.RawMessage `json:"claims"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid credential payload")
			return
		}
		if !validAdminS3CredentialDescription(body.Description) {
			s.writeError(w, 400, "400", "BadRequest", "Credential description must contain between 3 and 2000 characters")
			return
		}
		claims, err := adminS3CredentialClaims(body.Claims, tenant)
		if err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Credential claims must be an object containing a non-empty role")
			return
		}
		access, err := randomCredential(16)
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", "Unable to generate credential")
			return
		}
		secret, err := randomCredential(32)
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", "Unable to generate credential")
			return
		}
		encryptedSecret, err := auth.EncryptOpenSSL(secret, s.config.EncryptionKey)
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		encodedClaims, err := json.Marshal(claims)
		if err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid credential claims")
			return
		}
		var id string
		err = s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(r.Context(), "select pg_advisory_xact_lock(hashtextextended($1,0))", "go-storage:tenant-s3-credential-count:"+tenant); err != nil {
				return err
			}
			var count int
			if err := tx.QueryRow(r.Context(), "select count(*) from public.tenants_s3_credentials where tenant_id=$1", tenant).Scan(&count); err != nil {
				return err
			}
			if count >= adminS3CredentialLimit {
				return errAdminS3CredentialLimit
			}
			return tx.QueryRow(r.Context(), "insert into public.tenants_s3_credentials(tenant_id,access_key,secret_key,description,claims) values($1,$2,$3,$4,$5::json) returning id::text", tenant, access, encryptedSecret, body.Description, string(encodedClaims)).Scan(&id)
		})
		if err != nil {
			if errors.Is(err, errAdminS3CredentialLimit) {
				s.writeError(w, 400, "400", "MaximumCredentialsLimit", "You have reached the maximum number of credentials allowed")
				return
			}
			s.writeError(w, 400, "400", "BadRequest", err.Error())
			return
		}
		s.writeJSON(w, 201, adminS3CredentialCreateResponse{ID: id, AccessKey: access, SecretKey: secret, Description: body.Description})
	case http.MethodGet:
		values := []adminS3CredentialListItem{}
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			rows, e := tx.Query(r.Context(), "select id::text,description,access_key,created_at from public.tenants_s3_credentials where tenant_id=$1 order by created_at", tenant)
			if e != nil {
				return e
			}
			defer rows.Close()
			for rows.Next() {
				var item adminS3CredentialListItem
				var createdAt time.Time
				if e = rows.Scan(&item.ID, &item.Description, &item.AccessKey, &createdAt); e != nil {
					return e
				}
				item.CreatedAt = createdAt.UTC().Format("2006-01-02T15:04:05.000Z")
				values = append(values, item)
			}
			return rows.Err()
		})
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		s.writeJSON(w, 200, values)
	case http.MethodDelete:
		var body struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil || !nativeUUID(body.ID) {
			s.writeError(w, 400, "400", "BadRequest", "Credential id is required")
			return
		}
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			_, e := tx.Exec(r.Context(), "delete from public.tenants_s3_credentials where tenant_id=$1 and id=$2", tenant, body.ID)
			return e
		})
		if err != nil {
			s.writeError(w, 500, "500", "InternalError", err.Error())
			return
		}
		w.WriteHeader(204)
	default:
		s.writeError(w, 404, "404", "not_found", "Route not found")
	}
}

func adminS3CredentialClaims(raw json.RawMessage, tenant string) (map[string]any, error) {
	if len(raw) == 0 {
		return map[string]any{"role": "service_role", "issuer": "supabase.storage." + tenant}, nil
	}
	claims := map[string]any{}
	if err := json.Unmarshal(raw, &claims); err != nil || claims == nil {
		return nil, errors.New("claims must be an object")
	}
	role, ok := claims["role"].(string)
	if !ok || strings.TrimSpace(role) == "" {
		return nil, errors.New("claims role is required")
	}
	if sub, exists := claims["sub"]; exists {
		if _, ok := sub.(string); !ok {
			return nil, errors.New("claims sub must be a string")
		}
	}
	delete(claims, "iss")
	delete(claims, "issuer")
	delete(claims, "exp")
	delete(claims, "iat")
	claims["role"] = role
	claims["issuer"] = "supabase.storage." + tenant
	return claims, nil
}

func validAdminS3CredentialDescription(value string) bool {
	length := utf8.RuneCountInString(value)
	return length >= 3 && length <= 2000
}

func nativeUUID(value string) bool {
	parsed, err := uuid.Parse(value)
	if err != nil || len(value) != 36 || !strings.EqualFold(parsed.String(), value) {
		return false
	}
	version := value[14]
	variant := strings.ToLower(value[19:20])
	return version >= '0' && version <= '5' && strings.Contains("089ab", variant)
}

func randomCredential(byteLength int) (string, error) {
	data := make([]byte, byteLength)
	if _, err := rand.Read(data); err != nil {
		return "", err
	}
	return hex.EncodeToString(data), nil
}
func (s *Server) validAdminKey(got string) bool {
	for _, key := range s.config.AdminAPIKeys {
		if len(key) == len(got) && subtle.ConstantTimeCompare([]byte(key), []byte(got)) == 1 {
			return true
		}
	}
	return false
}
func (s *Server) handleAdminTenant(w http.ResponseWriter, r *http.Request, id string) {
	switch r.Method {
	case http.MethodGet:
		tenant, err := controlplane.LoadTenant(r.Context(), s.service.Database(), s.config.EncryptionKey, id)
		if err != nil {
			s.writeError(w, 404, "404", "NotFound", "Tenant not found")
			return
		}
		response := nativeTenantResponse(
			tenant,
			false,
			s.config.AdminReturnSensitiveData,
			s.config.IcebergEnabled,
			s.config.VectorEnabled,
		)
		response["capabilities"] = adminTenantCapabilities(tenant.MigrationsVersion, tenant.MigrationsStatus)
		s.writeJSON(w, 200, response)
	case http.MethodPost, http.MethodPut:
		var body map[string]any
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid tenant payload")
			return
		}
		err := s.writeNativeTenant(r.Context(), id, body, r.Method == http.MethodPut)
		if err != nil {
			s.writeError(w, 400, "400", "BadRequest", err.Error())
			return
		}
		s.notifyTenantChange(r.Context(), id)
		s.migrateTenantOrQueue(r.Context(), id)
		if r.Method == http.MethodPost {
			w.WriteHeader(201)
		} else {
			w.WriteHeader(204)
		}
	case http.MethodPatch:
		var body map[string]any
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
			s.writeError(w, 400, "400", "BadRequest", "Invalid tenant payload")
			return
		}
		err := s.patchNativeTenant(r.Context(), id, body)
		if err != nil {
			s.writeError(w, 404, "404", "NotFound", "Tenant not found")
			return
		}
		s.notifyTenantChange(r.Context(), id)
		_, changedDatabaseURL := body["databaseUrl"]
		_, changedPoolURL := body["databasePoolUrl"]
		features, _ := body["features"].(map[string]any)
		_, changedVectorFeature := features["vectorBuckets"]
		if changedDatabaseURL || changedPoolURL || changedVectorFeature {
			s.migrateTenantOrQueue(r.Context(), id)
		}
		w.WriteHeader(204)
	case http.MethodDelete:
		err := s.service.Database().Super(r.Context(), func(tx pgx.Tx) error {
			tag, e := tx.Exec(r.Context(), "delete from public.tenants where id=$1", id)
			if e == nil && tag.RowsAffected() == 0 {
				return pgx.ErrNoRows
			}
			return e
		})
		if err != nil {
			s.writeError(w, 404, "404", "NotFound", "Tenant not found")
			return
		}
		s.notifyTenantChange(r.Context(), id)
		w.WriteHeader(204)
	default:
		s.writeError(w, 404, "404", "not_found", "Route not found")
	}
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
