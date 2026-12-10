package queue

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	icebergcoord "github.com/zhangjunzhao/go-storage/internal/iceberg"
)

const testIcebergCatalogID = "6ef13c82-ff12-4f7a-af21-c08e488608c9"

type recordedExec struct {
	query string
	args  []any
}

type recordingIcebergTx struct {
	pgx.Tx
	calls []recordedExec
}

func (t *recordingIcebergTx) Exec(_ context.Context, query string, args ...any) (pgconn.CommandTag, error) {
	t.calls = append(t.calls, recordedExec{query: query, args: args})
	return pgconn.CommandTag{}, nil
}

func TestIcebergQueueContractsMatchNative(t *testing.T) {
	if DeleteIcebergResourcesQueueName != "delete-iceberg-resources" {
		t.Fatalf("delete queue = %q", DeleteIcebergResourcesQueueName)
	}
	if ReconcileIcebergCatalogQueueName != "reconcile-iceberg-catalog" {
		t.Fatalf("reconcile queue = %q", ReconcileIcebergCatalogQueueName)
	}
	if SyncIcebergCatalogIDsQueueName != "sync-iceberg-catalog-ids" {
		t.Fatalf("sync queue = %q", SyncIcebergCatalogIDsQueueName)
	}

	payload := newDeleteIcebergResourcesJob("tenant-a", testIcebergCatalogID)
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	if body["$version"] != "v1" || body["catalogId"] != testIcebergCatalogID {
		t.Fatalf("delete payload = %#v", body)
	}
	tenant, ok := body["tenant"].(map[string]any)
	if !ok || tenant["ref"] != "tenant-a" || tenant["host"] != "" {
		t.Fatalf("delete tenant payload = %#v", body["tenant"])
	}
}

func TestDeleteIcebergJobValidation(t *testing.T) {
	if _, err := decodeDeleteIcebergResourcesJob([]byte(`{"catalogId":"bad","tenant":{"ref":"tenant-a","host":""}}`), true); err == nil {
		t.Fatal("invalid catalog ID accepted")
	}
	if _, err := decodeDeleteIcebergResourcesJob([]byte(`{"catalogId":"`+testIcebergCatalogID+`","tenant":{"ref":"","host":""}}`), true); err == nil {
		t.Fatal("empty multitenant ref accepted")
	}
	payload, err := decodeDeleteIcebergResourcesJob([]byte(`{"$version":"v1","catalogId":"`+testIcebergCatalogID+`","tenant":{"ref":" tenant-a ","host":""}}`), true)
	if err != nil {
		t.Fatal(err)
	}
	if payload.Tenant.Ref != "tenant-a" {
		t.Fatalf("trimmed tenant ref = %q", payload.Tenant.Ref)
	}
}

func TestDeleteIcebergTxUsesNativePgBossOptions(t *testing.T) {
	tx := &recordingIcebergTx{}
	q := New(nil, config.Config{PGQueueEnabled: true, MultiTenant: true})
	if queued, err := q.EnqueueDeleteIcebergResourcesTx(t.Context(), tx, "tenant-a", testIcebergCatalogID); err != nil || !queued {
		t.Fatal(err)
	}
	if len(tx.calls) != 3 {
		t.Fatalf("Exec calls = %d, want dead-letter queue, work queue and job insert", len(tx.calls))
	}

	queueOptions, ok := tx.calls[1].args[1].([]byte)
	if !ok {
		t.Fatalf("queue options type = %T", tx.calls[1].args[1])
	}
	var options map[string]any
	if err := json.Unmarshal(queueOptions, &options); err != nil {
		t.Fatal(err)
	}
	if options["policy"] != "exactly_once" || options["retryLimit"] != float64(3) ||
		options["retryDelay"] != float64(5) || options["retryBackoff"] != false ||
		options["expireInSeconds"] != float64(7200) {
		t.Fatalf("work queue options = %#v", options)
	}

	insert := tx.calls[2]
	if !strings.Contains(insert.query, "singleton_on") || !strings.Contains(insert.query, "interval '1 hour'") {
		t.Fatalf("job insert does not retain native singleton/expiry fields: %s", insert.query)
	}
	if insert.args[1] != DeleteIcebergResourcesQueueName || insert.args[3] != icebergJobPriority ||
		insert.args[4] != icebergJobRetryLimit || insert.args[5] != icebergJobRetryDelay ||
		insert.args[6] != testIcebergCatalogID || insert.args[7] != icebergJobSingletonSeconds ||
		insert.args[9] != icebergJobExpireHours {
		t.Fatalf("job insert args = %#v", insert.args)
	}
	var payload deleteIcebergResourcesJob
	if err := json.Unmarshal(insert.args[2].([]byte), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.CatalogID != testIcebergCatalogID || payload.Tenant.Ref != "tenant-a" {
		t.Fatalf("inserted payload = %#v", payload)
	}
}

func TestDeleteIcebergRefusesDisabledQueue(t *testing.T) {
	q := New(nil, config.Config{})
	_, err := q.EnqueueDeleteIcebergResourcesTx(t.Context(), nil, "", testIcebergCatalogID)
	if err == nil || !strings.Contains(err.Error(), "PG_QUEUE_ENABLE=true") {
		t.Fatalf("disabled queue error = %v", err)
	}
}

func TestIcebergJobConfigEnablesOnlyTheWorkerCopy(t *testing.T) {
	q := New(nil, config.Config{
		IcebergEnabled:         false,
		IcebergCatalogURL:      "https://catalog.example/v1",
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "token",
		IcebergWarehouse:       "warehouse",
		MultiTenant:            true,
	})
	workerConfig := q.icebergJobConfig()
	if !workerConfig.IcebergEnabled {
		t.Fatal("durable job did not enable its worker-scoped Iceberg config")
	}
	if q.cfg.IcebergEnabled {
		t.Fatal("worker-scoped config mutated the global feature flag")
	}
	if workerConfig.IcebergCatalogURL != q.cfg.IcebergCatalogURL || workerConfig.IcebergWarehouse != q.cfg.IcebergWarehouse {
		t.Fatalf("worker config lost external Catalog settings: %#v", workerConfig)
	}
	if _, err := icebergcoord.NewCoordinator(&database.Pool{}, nil, workerConfig, "tenant-a"); err != nil {
		t.Fatalf("globally-disabled fleet job could not initialize coordinator: %v", err)
	}
}

func TestCatalogIDSyncDoesNotRequireRemoteCatalogConfiguration(t *testing.T) {
	coordinator, err := icebergcoord.NewCatalogIDCoordinator(&database.Pool{}, nil, config.Config{MultiTenant: true}, "")
	if err != nil {
		t.Fatalf("database-only coordinator rejected disabled Iceberg config: %v", err)
	}
	if coordinator == nil {
		t.Fatal("database-only coordinator is nil")
	}
}

func TestIcebergReconcileSchedulingCoversTenantLevelEnablement(t *testing.T) {
	tests := []struct {
		name string
		cfg  config.Config
		want bool
	}{
		{name: "enabled single tenant", cfg: config.Config{IcebergEnabled: true}, want: true},
		{name: "disabled single tenant", cfg: config.Config{}, want: false},
		{name: "globally disabled multitenant", cfg: config.Config{MultiTenant: true}, want: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := New(nil, test.cfg).shouldScheduleIcebergReconcile(); got != test.want {
				t.Fatalf("shouldScheduleIcebergReconcile() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestIcebergRetryDelayRemainsFixed(t *testing.T) {
	job := Job{RetryDelay: icebergJobRetryDelay, RetryBackoff: false, RetryCount: 3}
	if delay := jobRetryDelay(job); delay.Seconds() != icebergJobRetryDelay {
		t.Fatalf("retry delay = %s, want fixed %ds", delay, icebergJobRetryDelay)
	}
	job.RetryBackoff = true
	if delay := jobRetryDelay(job); delay.Seconds() != icebergJobRetryDelay*8 {
		t.Fatalf("backoff retry delay = %s, want %ds", delay, icebergJobRetryDelay*8)
	}
}
