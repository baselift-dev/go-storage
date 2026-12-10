package queue

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestQueueFailureMessageIsJSONBCompatibleAndBounded(t *testing.T) {
	message := queueFailureMessage(errors.New("left\x00right" + strings.Repeat("界", 9000)))
	if strings.ContainsRune(message, '\x00') || !strings.Contains(message, `\x00`) {
		t.Fatalf("sanitized failure message = %q", message[:min(len(message), 80)])
	}
	if len([]rune(message)) > 8193 {
		t.Fatalf("sanitized failure message runes = %d, want <= 8193", len([]rune(message)))
	}
	encoded, err := json.Marshal(map[string]string{"message": message})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), `\u0000`) {
		t.Fatalf("failure JSON still contains PostgreSQL-incompatible NUL: %s", encoded)
	}
}

func TestDisabledQueueDeliversLifecycleWebhookSynchronously(t *testing.T) {
	var received struct {
		Type   string       `json:"type"`
		Event  webhookEvent `json:"event"`
		Tenant struct {
			Ref string `json:"ref"`
		} `json:"tenant"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-key" {
			t.Errorf("Authorization = %q", got)
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Error(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	q := New(nil, config.Config{WebhookURL: server.URL, WebhookAPIKey: "test-key", StorageS3Region: "us-east-1"})
	err := q.EnqueueLifecycle(t.Context(), storage.LifecycleEvent{Type: "ObjectCreated:Post", TenantID: "tenant-a", BucketID: "images", Name: "cat.png", Version: "v1"})
	if err != nil {
		t.Fatal(err)
	}
	if received.Type != "Webhook" || received.Event.Type != "ObjectCreated:Post" {
		t.Fatalf("unexpected event: %#v", received)
	}
	if received.Tenant.Ref != "tenant-a" || received.Event.Payload["bucketId"] != "images" {
		t.Fatalf("unexpected tenant/payload: %#v", received)
	}
}

func TestTenantMigrationJobMatchesUpstreamQueueContract(t *testing.T) {
	job := tenantMigrationJob{Version: TenantMigrationPayloadVersion, TenantID: "tenant-a", UpToMigration: "go-storage-bootstrap-v1"}
	job.Tenant.Ref = "tenant-a"
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if TenantMigrationQueueName != "tenants-migrations-v2" {
		t.Fatalf("migration queue = %q", TenantMigrationQueueName)
	}
	if payload["$version"] != "v1" || payload["tenantId"] != "tenant-a" {
		t.Fatalf("unexpected migration payload: %#v", payload)
	}
	tenant, ok := payload["tenant"].(map[string]any)
	if !ok || tenant["ref"] != "tenant-a" || tenant["host"] != "" {
		t.Fatalf("unexpected migration tenant: %#v", payload)
	}
}

func TestEnqueueTenantMigrationRejectsNonCurrentGeneration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		q := New(nil, config.Config{PGQueueEnabled: enabled})
		for _, target := range []string{"", "go-storage-bootstrap-v10", "go-storage-bootstrap-v99"} {
			if err := q.EnqueueTenantMigration(t.Context(), "tenant-a", target); err == nil || !strings.Contains(err.Error(), "unsupported migration") {
				t.Errorf("enabled=%t target=%q error=%v", enabled, target, err)
			}
		}
	}
	q := New(nil, config.Config{})
	if err := q.EnqueueTenantMigration(t.Context(), "", database.CurrentBootstrapVersion); err == nil || !strings.Contains(err.Error(), "tenant id") {
		t.Fatalf("empty tenant error = %v", err)
	}
	if err := q.EnqueueTenantMigration(t.Context(), "tenant-a", database.CurrentBootstrapVersion); err != nil {
		t.Fatalf("disabled current migration = %v", err)
	}
}

func TestMigrationRescanStrategies(t *testing.T) {
	for _, test := range []struct {
		strategy string
		want     bool
	}{
		{strategy: "on_request"},
		{strategy: "progressive", want: true},
		{strategy: "full_fleet", want: true},
	} {
		if got := migrationRescanEnabled(test.strategy); got != test.want {
			t.Errorf("migrationRescanEnabled(%q) = %t, want %t", test.strategy, got, test.want)
		}
	}
}

func TestRunTenantMigrationRejectsWrongGenerationBeforeDatabaseAccess(t *testing.T) {
	validPayload := func() tenantMigrationJob {
		payload := tenantMigrationJob{
			Version:       TenantMigrationPayloadVersion,
			TenantID:      "tenant-a",
			UpToMigration: database.CurrentBootstrapVersion,
		}
		payload.Tenant.Ref = "tenant-a"
		return payload
	}
	encode := func(payload tenantMigrationJob) []byte {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	tests := []struct {
		name string
		job  Job
		want string
	}{
		{name: "wrong queue", job: Job{Name: "other", Data: encode(validPayload())}, want: "invalid tenant migration queue"},
		{name: "malformed", job: Job{Name: TenantMigrationQueueName, Data: []byte(`{`)}, want: "decode tenant migration payload"},
		{name: "missing payload version", job: func() Job {
			payload := validPayload()
			payload.Version = ""
			return Job{Name: TenantMigrationQueueName, Data: encode(payload)}
		}(), want: "payload version"},
		{name: "future payload version", job: func() Job {
			payload := validPayload()
			payload.Version = "v2"
			return Job{Name: TenantMigrationQueueName, Data: encode(payload)}
		}(), want: "payload version"},
		{name: "missing target", job: func() Job {
			payload := validPayload()
			payload.UpToMigration = ""
			return Job{Name: TenantMigrationQueueName, Data: encode(payload)}
		}(), want: "migration target"},
		{name: "old target", job: func() Job {
			payload := validPayload()
			payload.UpToMigration = "go-storage-bootstrap-v10"
			return Job{Name: TenantMigrationQueueName, Data: encode(payload)}
		}(), want: "migration target"},
		{name: "future target", job: func() Job {
			payload := validPayload()
			payload.UpToMigration = "go-storage-bootstrap-v99"
			return Job{Name: TenantMigrationQueueName, Data: encode(payload)}
		}(), want: "migration target"},
	}

	q := &Queue{}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := q.runTenantMigration(t.Context(), test.job); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("runTenantMigration() = %v, want %q", err, test.want)
			}
		})
	}
}

func TestJWKJobMatchesNativeKeyTypeContract(t *testing.T) {
	job := jwksJob{TenantID: "tenant-a", KeyType: "ES256"}
	job.Tenant.Ref = "tenant-a"
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["tenantId"] != "tenant-a" || payload["keyType"] != "ES256" {
		t.Fatalf("unexpected JWK queue payload: %#v", payload)
	}

	decoded, err := decodeJWKJob([]byte(`{"tenantId":"tenant-a","keyType":"es256","tenant":{"ref":"tenant-a"}}`))
	if err != nil || decoded.KeyType != "ES256" {
		t.Fatalf("decode ES256 JWK job = %#v, %v", decoded, err)
	}
	legacy, err := decodeJWKJob([]byte(`{"tenant":{"ref":"tenant-a"}}`))
	if err != nil || legacy.TenantID != "tenant-a" || legacy.KeyType != "" {
		t.Fatalf("decode legacy JWK job = %#v, %v", legacy, err)
	}
	if _, err := decodeJWKJob([]byte(`{"tenantId":"tenant-a","keyType":"RS256"}`)); err == nil {
		t.Fatal("decodeJWKJob accepted unsupported URL-signing key type")
	}
}

func TestTenantMigrationResetRejectsUnsupportedVersionBeforeEnqueue(t *testing.T) {
	q := New(nil, config.Config{PGQueueEnabled: true})
	err := q.EnqueueTenantMigrationReset(context.Background(), "tenant-a", "v0")
	if err == nil || !strings.Contains(err.Error(), "unsupported migration") {
		t.Fatalf("unsupported migration error = %v", err)
	}
}

func TestTenantMigrationResetWorkerRejectsGenerationMismatchBeforeDatabase(t *testing.T) {
	valid := tenantMigrationResetJob{
		Version:        TenantMigrationPayloadVersion,
		TenantID:       "tenant-a",
		UntilMigration: database.CurrentBootstrapVersion,
	}
	valid.Tenant.Ref = "tenant-a"
	jobs := []Job{
		{Name: "old-reset-queue", Data: mustMarshalQueueTest(t, valid)},
		{Name: TenantMigrationResetQueueName, Data: []byte(`{"tenantId":"tenant-a","untilMigration":"go-storage-bootstrap-v10","tenant":{"ref":"tenant-a"}}`)},
		{Name: TenantMigrationResetQueueName, Data: []byte(`{"$version":"v0","tenantId":"tenant-a","untilMigration":"go-storage-bootstrap-v11","tenant":{"ref":"tenant-a"}}`)},
	}
	q := New(nil, config.Config{})
	for _, job := range jobs {
		if err := q.runTenantMigrationReset(t.Context(), job); err == nil {
			t.Fatalf("reset worker accepted mismatched generation job: %+v", job)
		}
	}
}

func mustMarshalQueueTest(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
