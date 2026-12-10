package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type cleanupRoundTripper func(*http.Request) (*http.Response, error)

func (f cleanupRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLoadRunnerCleanupRecovery(t *testing.T) {
	const missing = `{"statusCode":"404","code":"NoSuchKey"}`
	type reply struct {
		status int
		body   string
		err    error
	}
	tests := []struct {
		name               string
		putFailed          bool
		getFailed          bool
		corruptGET         bool
		replies            []reply
		wantCleanupFailure bool
		wantAttempts       int
	}{
		{name: "503 then recovered", replies: []reply{{status: 503}, {status: 204}}, wantAttempts: 2},
		{name: "408 429 and 5xx recover", replies: []reply{{status: 408}, {status: 429}, {status: 500}, {status: 503}, {status: 204}}, wantAttempts: 5},
		{name: "ambiguous transport then absent after verified GET", replies: []reply{{err: io.ErrUnexpectedEOF}, {status: 400, body: missing}}, wantAttempts: 2},
		{name: "retryable response then absent after verified GET", replies: []reply{{status: 503}, {status: 400, body: missing}}, wantAttempts: 2},
		{name: "failed PUT stays failed after recovered cleanup", putFailed: true, replies: []reply{{status: 503}, {status: 400, body: missing}}, wantAttempts: 2},
		{name: "unverified GET does not authorize missing convergence", getFailed: true, replies: []reply{{err: io.ErrUnexpectedEOF}, {status: 400, body: missing}}, wantCleanupFailure: true, wantAttempts: 2},
		{name: "corrupt GET does not authorize missing convergence", corruptGET: true, replies: []reply{{status: 503}, {status: 400, body: missing}}, wantCleanupFailure: true, wantAttempts: 2},
		{name: "authorization stops retry chain", replies: []reply{{status: 503}, {status: 400, body: `{"statusCode":"403","code":"AccessDenied"}`}, {status: 204}}, wantCleanupFailure: true, wantAttempts: 2},
		{name: "bounded retry exhaustion", replies: []reply{{status: 503}, {status: 503}, {status: 503}}, wantCleanupFailure: true, wantAttempts: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenant := tenantConfig{ID: "tenant-a", Bucket: "bucket-a", Token: "test-token", objectComponent: "tenant-a"}
			policy := cleanupRetryPolicy{time.Second, len(tt.replies), time.Millisecond, 2 * time.Millisecond}
			cfg := loadConfig{Tenants: []tenantConfig{tenant}, RunID: "cleanup-recovery", MaxInFlight: 1, RequestTimeout: time.Second, cleanupPolicyOverride: &policy}
			runner := newLoadRunner(cfg)
			var payload []byte
			counts := make(map[string]int)
			runner.client.Transport = cleanupRoundTripper(func(r *http.Request) (*http.Response, error) {
				counts[r.Method]++
				response := &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")), Request: r}
				switch r.Method {
				case http.MethodPut:
					var err error
					payload, err = io.ReadAll(r.Body)
					_ = r.Body.Close()
					if err != nil {
						return nil, err
					}
					if tt.putFailed {
						response.StatusCode = 400
						response.Body = io.NopCloser(strings.NewReader(`{"code":"AccessDenied"}`))
					}
				case http.MethodGet:
					if tt.getFailed {
						response.StatusCode = 503
					} else {
						body := append([]byte(nil), payload...)
						if tt.corruptGET {
							body[0] ^= 0xff
						}
						response.Body = io.NopCloser(bytes.NewReader(body))
					}
				case http.MethodDelete:
					index := counts[r.Method] - 1
					if index >= len(tt.replies) {
						t.Errorf("unexpected DELETE retry %d", index+1)
						return nil, errors.New("unexpected retry")
					}
					reply := tt.replies[index]
					if reply.err != nil {
						return nil, reply.err
					}
					response.StatusCode = reply.status
					response.Body = io.NopCloser(strings.NewReader(reply.body))
				}
				return response, nil
			})
			result := runner.Execute(t.Context(), "http://fixture.invalid", tenant, 0, 128, false)
			wantSuccess := !tt.putFailed && !tt.getFailed && !tt.corruptGET && !tt.wantCleanupFailure
			if result.Success != wantSuccess || result.CleanupFailure != tt.wantCleanupFailure ||
				result.CleanupAttempts != uint64(tt.wantAttempts) || result.CleanupRetries != uint64(tt.wantAttempts-1) ||
				result.CleanupRecovered != !tt.wantCleanupFailure {
				t.Fatalf("unexpected result: %+v", result)
			}
			if counts[http.MethodPut] != 1 || counts[http.MethodDelete] != tt.wantAttempts || counts[http.MethodGet] > 1 {
				t.Fatalf("request counts = %v", counts)
			}
			if containsString(result.Errors, "put_status") != tt.putFailed || containsString(result.Errors, "get_status") != tt.getFailed || result.ChecksumMismatch != tt.corruptGET {
				t.Fatalf("original operation failure not preserved: %+v", result)
			}
			attempt := 0
			for _, diagnostic := range result.Diagnostics {
				if diagnostic.Operation != "delete" {
					continue
				}
				attempt++
				if diagnostic.Attempt != attempt || diagnostic.ObservedAt.IsZero() || diagnostic.Outcome == "" {
					t.Fatalf("missing attempt diagnostic: %+v", diagnostic)
				}
			}
			if attempt != tt.wantAttempts {
				t.Fatalf("diagnostic attempts = %d, want %d", attempt, tt.wantAttempts)
			}
			runner.collector.RecordIssued(tenant.ID)
			runner.collector.RecordResult(result)
			snapshot := runner.collector.Snapshot()
			if snapshot.CleanupAttempts != result.CleanupAttempts || snapshot.CleanupRetries != result.CleanupRetries ||
				snapshot.CleanupAttempts != snapshot.Tenants[tenant.ID].CleanupAttempts ||
				snapshot.CleanupRetries != snapshot.Tenants[tenant.ID].CleanupRetries ||
				snapshot.CleanupRecoveries != snapshot.Tenants[tenant.ID].CleanupRecoveries {
				t.Fatalf("cleanup evidence mismatch: %+v", snapshot)
			}
			wantStatus := "FAIL"
			if wantSuccess {
				wantStatus = "PASS"
			}
			if status := evaluateStatus(snapshot, false, cfg); status != wantStatus {
				t.Fatalf("status = %s, want %s", status, wantStatus)
			}
		})
	}
}

func TestRetryableCleanupDelete(t *testing.T) {
	for _, status := range []int{0, 200, 204, 301, 400, 401, 403, 404, 408, 422, 429, 500, 503, 599, 600} {
		for _, err := range []error{nil, io.ErrUnexpectedEOF} {
			want := status == 408 || status == 429 || (status >= 500 && status <= 599) ||
				((status == 0 || isSuccess(status)) && err != nil)
			if got := retryableCleanupDelete(status, err); got != want {
				t.Errorf("retryable(%d, %v) = %v, want %v", status, err, got, want)
			}
		}
	}
}

func TestCleanupBudgetAndDetachedContext(t *testing.T) {
	for _, mode := range []string{"request deadline", "backoff deadline", "detached cancellation"} {
		t.Run(mode, func(t *testing.T) {
			tenant := tenantConfig{ID: "tenant-a"}
			policy := cleanupRetryPolicy{20 * time.Millisecond, 3, 50 * time.Millisecond, 50 * time.Millisecond}
			runner := newLoadRunner(loadConfig{Tenants: []tenantConfig{tenant}, MaxInFlight: 1, RequestTimeout: time.Second, cleanupPolicyOverride: &policy})
			calls := 0
			runner.client.Transport = cleanupRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if mode == "request deadline" {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				status := 503
				if mode == "detached cancellation" {
					if r.Context().Err() != nil {
						t.Error("cleanup inherited parent cancellation")
					}
					status = 204
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
			})
			parent, cancel := context.WithCancel(t.Context())
			cancel()
			result := transactionResult{TenantID: tenant.ID}
			started := time.Now()
			got := runner.cleanupObject(parent, "http://fixture.invalid", tenant, "object", true, true, &result)
			if got != (mode == "detached cancellation") || calls != 1 || time.Since(started) > time.Second {
				t.Fatalf("cleanup = %v, calls=%d elapsed=%s result=%+v", got, calls, time.Since(started), result)
			}
			if mode != "detached cancellation" && len(result.Errors) == 0 {
				t.Fatal("exhausted deadline must remain an operation failure")
			}
		})
	}
}

func TestCleanupConfigurationAndBoundedDiagnostics(t *testing.T) {
	base := []string{"--endpoints", "http://fixture.invalid", "--tenants", `[{"id":"tenant-a","bucket":"bucket-a","token":"test-token"}]`, "--seed", "1"}
	for _, value := range []string{"", "5s", "0s", "-1s", "61s"} {
		args := append([]string(nil), base...)
		if value != "" {
			args = append(args, "--cleanup-timeout", value)
		}
		cfg, err := parseCLI(args)
		invalid := value == "0s" || value == "-1s" || value == "61s"
		if (err != nil) != invalid {
			t.Fatalf("cleanup-timeout %q: %v", value, err)
		}
		if invalid {
			continue
		}
		want := value
		if want == "" {
			want = "1m0s"
		}
		published := cfg.public()
		if published.CleanupTimeout != want || published.CleanupMaxAttempts != 16 || published.CleanupRetryInitialDelay != "100ms" || published.CleanupRetryMaxDelay != "2s" {
			t.Fatalf("cleanup configuration = %+v", published)
		}
		raw, err := json.Marshal(published)
		if err != nil || strings.Contains(string(raw), "test-token") {
			t.Fatalf("public configuration leaked secret or failed: %s %v", raw, err)
		}
	}
	collector := newCollector([]tenantConfig{{ID: "tenant-a"}})
	for index := 0; index < 8; index++ {
		collector.RecordResult(transactionResult{TenantID: "tenant-a", CleanupAttempts: 16, CleanupRetries: 15, Diagnostics: make([]failureDiagnostic, 16)})
	}
	snapshot := collector.Snapshot()
	if len(collector.Diagnostics()) != 100 || snapshot.DiagnosticsDropped != 28 || snapshot.Tenants["tenant-a"].DiagnosticsDropped != 28 || snapshot.CleanupAttempts != 128 || snapshot.CleanupRetries != 120 {
		t.Fatalf("bounded diagnostics/counters = %+v; detailed count=%d", snapshot, len(collector.Diagnostics()))
	}
}

func TestLoadRunnerCleanupAfterPUT(t *testing.T) {
	const missingObject = `{"statusCode":"404","error":"not_found","message":"Object not found","code":"NoSuchKey"}`
	const deniedPUT = `{"statusCode":"400","error":"BadRequest","message":"write object data: Access Denied.","code":"InvalidRequest"}`
	tests := []struct {
		name               string
		putSucceeded       bool
		deleteStatus       int
		deleteBody         string
		wantCleanupFailure bool
	}{
		{name: "failed PUT native missing object", deleteStatus: 400, deleteBody: missingObject},
		{name: "failed PUT HTTP missing object", deleteStatus: 404, deleteBody: "not found"},
		{name: "failed PUT successful cleanup", deleteStatus: 200},
		{name: "successful PUT successful cleanup", putSucceeded: true, deleteStatus: 200},
		{name: "successful PUT native missing object", putSucceeded: true, deleteStatus: 400, deleteBody: missingObject, wantCleanupFailure: true},
		{name: "successful PUT HTTP missing object", putSucceeded: true, deleteStatus: 404, wantCleanupFailure: true},
		{name: "malformed JSON", deleteStatus: 400, deleteBody: `{"statusCode":"404","code":"NoSuchKey"`, wantCleanupFailure: true},
		{name: "trailing JSON", deleteStatus: 400, deleteBody: missingObject + `{}`, wantCleanupFailure: true},
		{name: "plain message", deleteStatus: 400, deleteBody: "NoSuchKey Object not found", wantCleanupFailure: true},
		{name: "empty body", deleteStatus: 400, wantCleanupFailure: true},
		{name: "missing code", deleteStatus: 400, deleteBody: `{"statusCode":"404","message":"Object not found"}`, wantCleanupFailure: true},
		{name: "missing semantic status", deleteStatus: 400, deleteBody: `{"code":"NoSuchKey"}`, wantCleanupFailure: true},
		{name: "wrong semantic status", deleteStatus: 400, deleteBody: `{"statusCode":"400","code":"NoSuchKey"}`, wantCleanupFailure: true},
		{name: "numeric semantic status", deleteStatus: 400, deleteBody: `{"statusCode":404,"code":"NoSuchKey"}`, wantCleanupFailure: true},
		{name: "missing bucket", deleteStatus: 400, deleteBody: `{"statusCode":"404","code":"NoSuchBucket"}`, wantCleanupFailure: true},
		{name: "access denied", deleteStatus: 400, deleteBody: `{"statusCode":"404","code":"AccessDenied"}`, wantCleanupFailure: true},
		{name: "wrong HTTP status", deleteStatus: 403, deleteBody: missingObject, wantCleanupFailure: true},
		{name: "truncated valid JSON prefix", deleteStatus: 400, deleteBody: missingObject + strings.Repeat(" ", maxErrorBodyBytes), wantCleanupFailure: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			requests := make(map[string]int)
			var payload []byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				requests[r.Method]++
				switch r.Method {
				case http.MethodPut:
					var err error
					payload, err = io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read PUT: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					if !tt.putSucceeded {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = io.WriteString(w, deniedPUT)
					}
				case http.MethodGet:
					_, _ = w.Write(payload)
				case http.MethodDelete:
					w.WriteHeader(tt.deleteStatus)
					_, _ = io.WriteString(w, tt.deleteBody)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			defer server.Close()

			tenant := tenantConfig{ID: "tenant-a", Bucket: "bucket-a", Token: "test-token", objectComponent: "tenant-a"}
			cfg := loadConfig{Tenants: []tenantConfig{tenant}, RunID: "cleanup-test", MaxInFlight: 1, RequestTimeout: time.Second}
			runner := newLoadRunner(cfg)
			defer runner.client.CloseIdleConnections()
			result := runner.Execute(t.Context(), server.URL, tenant, 0, 128, false)
			wantSuccess := tt.putSucceeded && !tt.wantCleanupFailure
			if result.Success != wantSuccess || result.CleanupFailure != tt.wantCleanupFailure {
				t.Fatalf("result = %+v, want success=%v cleanupFailure=%v", result, wantSuccess, tt.wantCleanupFailure)
			}
			if containsString(result.Errors, "put_status") != !tt.putSucceeded ||
				containsString(result.Errors, "cleanup_delete_status") != tt.wantCleanupFailure {
				t.Fatalf("operation errors = %v", result.Errors)
			}
			if !tt.putSucceeded {
				if len(result.Diagnostics) == 0 || result.Diagnostics[0].Operation != "put" || result.Diagnostics[0].Body != deniedPUT {
					t.Fatalf("original PUT diagnostic lost: %+v", result.Diagnostics)
				}
			}

			runner.collector.RecordIssued(tenant.ID)
			runner.collector.RecordResult(result)
			snapshot := runner.collector.Snapshot()
			wantStatus := "FAIL"
			if wantSuccess {
				wantStatus = "PASS"
			}
			if status := evaluateStatus(snapshot, false, cfg); status != wantStatus {
				t.Fatalf("strict gate = %s, want %s; snapshot=%+v", status, wantStatus, snapshot)
			}

			mu.Lock()
			defer mu.Unlock()
			wantGET := 0
			if tt.putSucceeded {
				wantGET = 1
			}
			if requests[http.MethodPut] != 1 || requests[http.MethodDelete] != 1 || requests[http.MethodGet] != wantGET {
				t.Fatalf("request counts = %v; operation retries must not be added", requests)
			}
		})
	}
}
