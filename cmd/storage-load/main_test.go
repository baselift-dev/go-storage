package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	mathrand "math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPayloadOracleIsDeterministicAndDetectsCorruption(t *testing.T) {
	oracle := newPayloadOracle("tenant-a/object-a", 8_193)
	expected, err := oracle.expectedSHA256()
	if err != nil {
		t.Fatal(err)
	}
	first := make([]byte, oracle.size)
	second := make([]byte, oracle.size)
	if _, err := oracle.Reader().Read(first); err != nil {
		t.Fatal(err)
	}
	if _, err := oracle.Reader().Read(second); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("same payload identity produced different bytes")
	}
	if read, err := oracle.Verify(bytes.NewReader(first), expected); err != nil || read != oracle.size {
		t.Fatalf("Verify(valid) = %d, %v", read, err)
	}

	corrupted := append([]byte(nil), first...)
	corrupted[len(corrupted)/2] ^= 0xff
	if _, err := oracle.Verify(bytes.NewReader(corrupted), expected); !errors.Is(err, errOracleChecksum) {
		t.Fatalf("Verify(corrupt) error = %v, want checksum mismatch", err)
	}
	if _, err := oracle.Verify(bytes.NewReader(first[:len(first)-1]), expected); !errors.Is(err, errOracleSize) {
		t.Fatalf("Verify(short) error = %v, want size mismatch", err)
	}
	long := append(append([]byte(nil), first...), 0)
	if _, err := oracle.Verify(bytes.NewReader(long), expected); !errors.Is(err, errOracleSize) {
		t.Fatalf("Verify(long) error = %v, want size mismatch", err)
	}

	other := newPayloadOracle("tenant-a/object-b", oracle.size)
	otherHash, err := other.expectedSHA256()
	if err != nil {
		t.Fatal(err)
	}
	if equalDigest(expected[:], otherHash[:]) {
		t.Fatal("different payload identities produced the same checksum")
	}
}

func TestPercentileHistogram(t *testing.T) {
	histogram := newPercentileHistogram([]time.Duration{
		time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
		4 * time.Millisecond,
		5 * time.Millisecond,
	})
	for _, value := range []time.Duration{
		time.Millisecond,
		2 * time.Millisecond,
		3 * time.Millisecond,
		4 * time.Millisecond,
	} {
		histogram.Observe(value)
	}
	if got := histogram.Percentile(0.50); got != 2*time.Millisecond {
		t.Fatalf("p50 = %s, want 2ms", got)
	}
	if got := histogram.Percentile(0.95); got != 4*time.Millisecond {
		t.Fatalf("p95 = %s, want 4ms", got)
	}
	if got := histogram.Percentile(0.99); got != 4*time.Millisecond {
		t.Fatalf("p99 = %s, want 4ms", got)
	}
	if got := histogram.Summary(); got.Count != 4 || got.Max != 4 {
		t.Fatalf("summary = %+v", got)
	}
}

func TestTenantSelectorUsesConfiguredHotFraction(t *testing.T) {
	tenants := []tenantConfig{{ID: "hot"}, {ID: "cold-a"}, {ID: "cold-b"}}
	selector := newTenantSelector(tenants, 0.70, mathrand.New(mathrand.NewSource(7)))
	counts := map[string]int{}
	const samples = 100_000
	for range samples {
		counts[selector.Select().ID]++
	}
	hotShare := float64(counts["hot"]) / samples
	if hotShare < 0.69 || hotShare > 0.71 {
		t.Fatalf("hot share = %.4f, want approximately 0.70", hotShare)
	}
	coldDifference := counts["cold-a"] - counts["cold-b"]
	if coldDifference < 0 {
		coldDifference = -coldDifference
	}
	if coldDifference > samples/100 {
		t.Fatalf("cold tenant selection is imbalanced: %+v", counts)
	}

	uniform := newTenantSelector(tenants, 0, mathrand.New(mathrand.NewSource(11)))
	counts = map[string]int{}
	for range samples {
		counts[uniform.Select().ID]++
	}
	for _, tenant := range tenants {
		share := float64(counts[tenant.ID]) / samples
		if share < 0.32 || share > 0.35 {
			t.Fatalf("uniform share for %s = %.4f", tenant.ID, share)
		}
	}

	single := newTenantSelector(tenants[:1], 0.25, mathrand.New(mathrand.NewSource(13)))
	for range 100 {
		if got := single.Select().ID; got != "hot" {
			t.Fatalf("single tenant selection = %q", got)
		}
	}
}

func TestSmokeSeedProducesUsefulSmallSampleHotspotEvidence(t *testing.T) {
	tenants := make([]tenantConfig, 8)
	for index := range tenants {
		tenants[index].ID = "tenant-" + string(rune('0'+index))
	}
	selector := newTenantSelector(tenants, 0.70, mathrand.New(mathrand.NewSource(20261009)))
	counts := map[string]int{}
	for range 20 {
		counts[selector.Select().ID]++
	}
	hotShare := float64(counts[tenants[0].ID]) / 20
	if hotShare < 0.50 || hotShare > 0.90 {
		t.Fatalf("20-request hot share = %.2f, want within smoke validation band", hotShare)
	}
	coldActive := 0
	for _, tenant := range tenants[1:] {
		if counts[tenant.ID] > 0 {
			coldActive++
		}
	}
	if coldActive == 0 {
		t.Fatal("20-request smoke sample did not activate any cold tenant")
	}
}

func TestEvaluateStatus(t *testing.T) {
	strict := loadConfig{}
	clean := metricSnapshot{Issued: 10, Completed: 10}
	if got := evaluateStatus(clean, false, strict); got != "PASS" {
		t.Fatalf("clean status = %q", got)
	}
	checksumMismatch := clean
	checksumMismatch.Failed = 1
	checksumMismatch.ChecksumMismatches = 1
	checksumMismatch.ErrorRate = 0.1
	permissive := loadConfig{AllowErrors: true, MaxErrorRate: 1, MaxDropRate: 1}
	if got := evaluateStatus(checksumMismatch, false, permissive); got != "FAIL" {
		t.Fatalf("checksum mismatch status = %q, want hard failure", got)
	}
	failed := clean
	failed.Failed = 1
	failed.Errors = 1
	failed.ErrorRate = 0.1
	if got := evaluateStatus(failed, false, strict); got != "FAIL" {
		t.Fatalf("strict error status = %q", got)
	}
	if got := evaluateStatus(failed, false, loadConfig{MaxErrorRate: 0.1}); got != "PASS_WITH_ERRORS" {
		t.Fatalf("budgeted error status = %q", got)
	}
	dropped := clean
	dropped.Dropped = 1
	dropped.DropRate = 1.0 / 11.0
	if got := evaluateStatus(dropped, false, loadConfig{MaxDropRate: 0.1}); got != "PASS_WITH_ERRORS" {
		t.Fatalf("budgeted drop status = %q", got)
	}
	if got := evaluateStatus(clean, true, permissive); got != "INTERRUPTED" {
		t.Fatalf("interrupted status = %q", got)
	}
}

func TestPlannedTransactions(t *testing.T) {
	tests := []struct {
		name string
		cfg  loadConfig
		want float64
	}{
		{
			name: "constant",
			cfg:  loadConfig{Duration: 15 * time.Minute, RPS: 30},
			want: 27_000,
		},
		{
			name: "hourly bursts begin after first hour",
			cfg: loadConfig{
				Duration: 72 * time.Hour, RPS: 18,
				BurstEvery: time.Hour, BurstDuration: 5 * time.Minute, BurstRPS: 30,
			},
			want: 4_921_200,
		},
		{
			name: "partial final burst",
			cfg: loadConfig{
				Duration: 65 * time.Minute, RPS: 10,
				BurstEvery: time.Hour, BurstDuration: 10 * time.Minute, BurstRPS: 20,
			},
			want: 42_000,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := plannedTransactions(test.cfg); got != test.want {
				t.Fatalf("plannedTransactions() = %v, want %v", got, test.want)
			}
		})
	}
}

func TestArrivalIntervalDoesNotOverscheduleExclusiveBoundary(t *testing.T) {
	for _, test := range []struct {
		rate     float64
		duration time.Duration
		want     int
	}{
		{rate: 30, duration: 3 * time.Second, want: 90},
		{rate: 7, duration: 3 * time.Second, want: 21},
		{rate: 40, duration: 5 * time.Second, want: 200},
	} {
		interval := arrivalInterval(test.rate)
		count := 0
		for scheduled := time.Duration(0); scheduled < test.duration; scheduled += interval {
			count++
		}
		if count != test.want {
			t.Fatalf("rate %.2f for %s schedules %d transactions, want %d", test.rate, test.duration, count, test.want)
		}
	}
}

func TestRunLoadHonorsConfiguredDuration(t *testing.T) {
	var body []byte
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		switch request.Method {
		case http.MethodPut:
			body, _ = io.ReadAll(request.Body)
			response.WriteHeader(http.StatusOK)
		case http.MethodGet:
			_, _ = response.Write(body)
		case http.MethodDelete:
			body = nil
			response.WriteHeader(http.StatusOK)
		default:
			response.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	duration := 50 * time.Millisecond
	tenant := tenantConfig{
		ID: "tenant-a", Bucket: "bucket-a", Token: "service-token",
		Host: "tenant-a.storage.local", objectComponent: "tenant-component",
	}
	cfg := loadConfig{
		Endpoints: []string{server.URL}, Tenants: []tenantConfig{tenant}, Duration: duration,
		RPS: 20, PayloadSizes: []int64{128}, ReportInterval: time.Hour,
		RunID: "duration-test", MaxInFlight: 4, RequestTimeout: time.Second,
		configuredTenantIDs: []string{tenant.ID},
	}
	events := &eventSink{encoder: json.NewEncoder(io.Discard)}
	summary, err := runLoad(t.Context(), cfg, events)
	if err != nil {
		t.Fatal(err)
	}
	if summary.ElapsedSeconds < duration.Seconds() {
		t.Fatalf("elapsed = %.6fs, want at least %.6fs", summary.ElapsedSeconds, duration.Seconds())
	}
	if summary.ScheduledTransactions != 1 || summary.TargetTransactions != 1 {
		t.Fatalf("scheduled=%d target=%v, want 1/1", summary.ScheduledTransactions, summary.TargetTransactions)
	}
}

func TestParseCLIErrorBudgetDefaults(t *testing.T) {
	base := []string{
		"--endpoints", "http://127.0.0.1:5000",
		"--tenants", `[{"id":"tenant-a","bucket":"bucket-a","token":"secret"}]`,
		"--seed", "1",
	}
	strict, err := parseCLI(base)
	if err != nil {
		t.Fatal(err)
	}
	if strict.MaxErrorRate != 0 || strict.MaxDropRate != 0 {
		t.Fatalf("strict budgets = error %v drop %v", strict.MaxErrorRate, strict.MaxDropRate)
	}

	allowed, err := parseCLI(append(append([]string(nil), base...), "--allow-errors"))
	if err != nil {
		t.Fatal(err)
	}
	if allowed.MaxErrorRate != 1 || allowed.MaxDropRate != 1 {
		t.Fatalf("allow-errors budgets = error %v drop %v", allowed.MaxErrorRate, allowed.MaxDropRate)
	}

	explicit, err := parseCLI(append(append([]string(nil), base...),
		"--allow-errors", "--max-error-rate", "0.02", "--max-drop-rate", "0.03"))
	if err != nil {
		t.Fatal(err)
	}
	if explicit.MaxErrorRate != 0.02 || explicit.MaxDropRate != 0.03 {
		t.Fatalf("explicit budgets = error %v drop %v", explicit.MaxErrorRate, explicit.MaxDropRate)
	}
}

func TestLoadRunnerTransactionAndChecksumOracle(t *testing.T) {
	var mu sync.Mutex
	objects := map[string][]byte{}
	corruptReads := false
	timeoutPuts := false
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer service-token" || request.Header.Get("X-Forwarded-Host") != "tenant-a.storage.local" {
			http.Error(response, "missing tenant headers", http.StatusUnauthorized)
			return
		}
		key := request.URL.Path
		if strings.HasPrefix(key, "/object/authenticated/") {
			key = "/object/" + strings.TrimPrefix(key, "/object/authenticated/")
		}
		switch request.Method {
		case http.MethodPut:
			body := new(bytes.Buffer)
			_, _ = body.ReadFrom(request.Body)
			mu.Lock()
			objects[key] = append([]byte(nil), body.Bytes()...)
			timeoutPut := timeoutPuts
			mu.Unlock()
			if timeoutPut {
				time.Sleep(100 * time.Millisecond)
			}
			response.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			body, exists := objects[key]
			body = append([]byte(nil), body...)
			corruptRead := corruptReads
			mu.Unlock()
			if !exists {
				http.NotFound(response, request)
				return
			}
			if corruptRead && len(body) != 0 {
				body[len(body)/2] ^= 0xff
			}
			_, _ = response.Write(body)
		case http.MethodDelete:
			mu.Lock()
			_, exists := objects[key]
			delete(objects, key)
			mu.Unlock()
			if !exists {
				response.WriteHeader(http.StatusNotFound)
				return
			}
			response.WriteHeader(http.StatusOK)
		default:
			response.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()

	tenant := tenantConfig{
		ID: "tenant-a", Bucket: "bucket-a", Token: "service-token",
		Host: "tenant-a.storage.local", objectComponent: "tenant-component",
	}
	runner := newLoadRunner(loadConfig{
		Tenants: []tenantConfig{tenant}, RunID: "test-run", MaxInFlight: 4,
		RequestTimeout: 5 * time.Second,
	})
	result := runner.Execute(t.Context(), server.URL, tenant, 1, 4_097, false)
	if !result.Success || result.ChecksumMismatch || len(result.Errors) != 0 {
		t.Fatalf("successful result = %+v", result)
	}
	if result.UploadedBytes != 4_097 || result.DownloadedBytes != 4_097 {
		t.Fatalf("bytes = upload %d download %d", result.UploadedBytes, result.DownloadedBytes)
	}
	if len(result.HTTPStatus) != 3 {
		t.Fatalf("HTTP statuses = %#v", result.HTTPStatus)
	}
	mu.Lock()
	remaining := len(objects)
	mu.Unlock()
	if remaining != 0 {
		t.Fatalf("transaction left %d objects", remaining)
	}

	mu.Lock()
	corruptReads = true
	mu.Unlock()
	result = runner.Execute(t.Context(), server.URL, tenant, 2, 4_097, false)
	if result.Success || !result.ChecksumMismatch {
		t.Fatalf("corrupt result = %+v", result)
	}
	mu.Lock()
	remaining = len(objects)
	mu.Unlock()
	if remaining != 0 {
		t.Fatalf("checksum failure left %d objects", remaining)
	}

	mu.Lock()
	corruptReads = false
	timeoutPuts = true
	mu.Unlock()
	runner.client.Timeout = 20 * time.Millisecond
	result = runner.Execute(t.Context(), server.URL, tenant, 3, 4_097, false)
	if result.Success || result.CleanupFailure || !containsString(result.Errors, "put_transport") {
		t.Fatalf("timed-out committed PUT result = %+v", result)
	}
	mu.Lock()
	remaining = len(objects)
	mu.Unlock()
	if remaining != 0 {
		t.Fatalf("timed-out committed PUT left %d objects", remaining)
	}
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func TestSummaryHasRequiredTopLevelFields(t *testing.T) {
	summary := finalSummary{
		Status: "FAIL",
		metricSnapshot: metricSnapshot{
			Issued: 2, Completed: 2, Dropped: 1, Errors: 1, ChecksumMismatches: 1,
			LatencyMS: latencySummary{P99: 12.5},
		},
	}
	raw, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{
		"status", "issued", "completed", "dropped", "errors", "errorRate", "dropRate",
		"checksumMismatches", "cleanupFailures", "latencyMs", "scheduledTransactions",
		"targetTransactions", "scheduleRatio", "achievedTPS",
	} {
		if _, exists := decoded[key]; !exists {
			t.Fatalf("summary is missing top-level key %q: %s", key, raw)
		}
	}
	latency, ok := decoded["latencyMs"].(map[string]any)
	if !ok || latency["p99"] != 12.5 {
		t.Fatalf("summary latencyMs = %#v", decoded["latencyMs"])
	}
}
