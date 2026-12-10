package server

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPMetricControlsStopCollectionAndHideDisabledFamilies(t *testing.T) {
	defer processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: true,
	})

	metrics := newHTTPMetrics()
	processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: false,
		httpMetricDefinitions[1].name: false,
	})
	metrics.observe("GET", "/status", 200, time.Second)
	response := httptest.NewRecorder()
	metrics.write(response)
	if response.Body.Len() != 0 {
		t.Fatalf("disabled metrics response = %q", response.Body.String())
	}

	processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: true,
		httpMetricDefinitions[1].name: false,
	})
	metrics.observe("GET", "/status", 200, time.Second)
	response = httptest.NewRecorder()
	metrics.write(response)
	if !strings.Contains(response.Body.String(), `storage_http_requests_total{method="GET",route="/status",status="200"} 1`) {
		t.Fatalf("enabled counter response = %q", response.Body.String())
	}
	if strings.Contains(response.Body.String(), "storage_http_request_duration_seconds") {
		t.Fatalf("disabled duration family was exposed: %q", response.Body.String())
	}

	processHTTPMetricControls.apply(map[string]bool{
		httpMetricDefinitions[0].name: false,
		httpMetricDefinitions[1].name: true,
	})
	metrics.observe("GET", "/status", 200, 2*time.Second)
	response = httptest.NewRecorder()
	metrics.write(response)
	if strings.Contains(response.Body.String(), "storage_http_requests_total") {
		t.Fatalf("disabled counter family was exposed: %q", response.Body.String())
	}
	if !strings.Contains(response.Body.String(), `storage_http_request_duration_seconds_sum{method="GET",route="/status",status="200"} 2`) ||
		!strings.Contains(response.Body.String(), `storage_http_request_duration_seconds_count{method="GET",route="/status",status="200"} 1`) ||
		!strings.Contains(response.Body.String(), `# TYPE storage_http_request_duration_seconds histogram`) ||
		!strings.Contains(response.Body.String(), `storage_http_request_duration_seconds_bucket{method="GET",route="/status",status="200",le="2.5"} 1`) ||
		!strings.Contains(response.Body.String(), `storage_http_request_duration_seconds_bucket{method="GET",route="/status",status="200",le="1"} 0`) {
		t.Fatalf("enabled duration response = %q", response.Body.String())
	}
}
