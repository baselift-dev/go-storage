package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	appconfig "github.com/zhangjunzhao/go-storage/internal/config"
)

type icebergRoundTripFunc func(*http.Request) (*http.Response, error)

func (fn icebergRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

type icebergFailingResponseBody struct{ err error }

func (body icebergFailingResponseBody) Read([]byte) (int, error) { return 0, body.err }
func (body icebergFailingResponseBody) Close() error             { return nil }

func tokenRemoteConfig(rawURL, pathMode string) appconfig.Config {
	return appconfig.Config{
		IcebergCatalogURL:      rawURL,
		IcebergCatalogAuthType: "token",
		IcebergCatalogToken:    "catalog-token",
		IcebergCatalogPathMode: pathMode,
		StorageS3Region:        "us-east-1",
	}
}

func staticSigV4RemoteConfig(rawURL string) appconfig.Config {
	return appconfig.Config{
		IcebergCatalogURL:      rawURL,
		IcebergCatalogAuthType: "sigv4",
		IcebergCatalogPathMode: appconfig.IcebergCatalogPathModeWarehouse,
		StorageS3Region:        "us-east-1",
		AWSAccessKeyID:         "AKIDEXAMPLE",
		AWSSecretAccessKey:     "secret",
	}
}

func TestNewRemoteValidatesConfiguration(t *testing.T) {
	valid := tokenRemoteConfig("https://catalog.example/iceberg/v1", appconfig.IcebergCatalogPathModeWarehouse)
	tests := []struct {
		name   string
		mutate func(*appconfig.Config)
	}{
		{name: "invalid URL", mutate: func(c *appconfig.Config) { c.IcebergCatalogURL = "://bad" }},
		{name: "unsupported scheme", mutate: func(c *appconfig.Config) { c.IcebergCatalogURL = "ftp://catalog.example/v1" }},
		{name: "URL user info", mutate: func(c *appconfig.Config) { c.IcebergCatalogURL = "https://user:password@catalog.example/v1" }},
		{name: "URL query", mutate: func(c *appconfig.Config) { c.IcebergCatalogURL += "?secret=value" }},
		{name: "URL fragment", mutate: func(c *appconfig.Config) { c.IcebergCatalogURL += "#fragment" }},
		{name: "unknown path mode", mutate: func(c *appconfig.Config) { c.IcebergCatalogPathMode = "retry" }},
		{name: "invalid signing service", mutate: func(c *appconfig.Config) { c.IcebergCatalogSigV4Service = "glue/service" }},
		{name: "unknown auth", mutate: func(c *appconfig.Config) { c.IcebergCatalogAuthType = "basic" }},
		{name: "missing token", mutate: func(c *appconfig.Config) { c.IcebergCatalogToken = "" }},
		{name: "token header injection", mutate: func(c *appconfig.Config) { c.IcebergCatalogToken = "token\r\nX-Evil: yes" }},
		{name: "partial static credentials", mutate: func(c *appconfig.Config) {
			c.IcebergCatalogAuthType = "sigv4"
			c.AWSAccessKeyID = "access"
		}},
		{name: "session token without static credentials", mutate: func(c *appconfig.Config) {
			c.IcebergCatalogAuthType = "sigv4"
			c.AWSSessionToken = "session"
		}},
		{name: "missing region", mutate: func(c *appconfig.Config) {
			c.IcebergCatalogAuthType = "sigv4"
			c.AWSAccessKeyID = "access"
			c.AWSSecretAccessKey = "secret"
			c.StorageS3Region = ""
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := valid
			test.mutate(&cfg)
			if _, err := newRemote(cfg); err == nil {
				t.Fatal("newRemote() error = nil, want configuration error")
			}
		})
	}

	client, err := newRemote(tokenRemoteConfig("https://catalog.example/iceberg/v1", ""))
	if err != nil {
		t.Fatalf("newRemote() error = %v", err)
	}
	if client.pathMode != appconfig.IcebergCatalogPathModeWarehouse {
		t.Fatalf("default path mode = %q, want warehouse", client.pathMode)
	}

	client, err = newRemote(staticSigV4RemoteConfig("https://catalog.example/iceberg/v1"))
	if err != nil || client.credentialProvider == nil {
		t.Fatalf("newRemote(static SigV4) = (%v, %v), want client with provider", client, err)
	}
}

func TestSigV4UsesDefaultProviderChainAndSessionToken(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "provider-access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "provider-secret")
	t.Setenv("AWS_SESSION_TOKEN", "provider-session")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	cfg := appconfig.Config{
		IcebergCatalogURL:      "https://catalog.example/iceberg/v1",
		IcebergCatalogAuthType: "sigv4",
		IcebergCatalogPathMode: appconfig.IcebergCatalogPathModeWarehouse,
		StorageS3Region:        "us-east-1",
	}
	client, err := newRemote(cfg)
	if err != nil {
		t.Fatalf("newRemote() error = %v", err)
	}
	client.now = func() time.Time { return time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC) }

	req, err := http.NewRequest(http.MethodGet, "https://catalog.example/iceberg/v1/warehouse/namespaces", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.authorize(context.Background(), req, nil); err != nil {
		t.Fatalf("authorize() error = %v", err)
	}
	if got, want := req.Header.Get("X-Amz-Security-Token"), "provider-session"; got != want {
		t.Fatalf("X-Amz-Security-Token = %q, want %q", got, want)
	}
	authorization := req.Header.Get("Authorization")
	if !strings.Contains(authorization, "Credential=provider-access/") {
		t.Fatalf("Authorization does not use provider credentials: %q", authorization)
	}
	if !strings.Contains(authorization, "x-amz-security-token") {
		t.Fatalf("session token is not signed: %q", authorization)
	}
}

func TestSigV4StaticCredentialsIncludeSessionToken(t *testing.T) {
	cfg := staticSigV4RemoteConfig("https://catalog.example/iceberg/v1")
	cfg.AWSSessionToken = "static-session"
	cfg.IcebergCatalogSigV4Service = "glue"
	client, err := newRemote(cfg)
	if err != nil {
		t.Fatalf("newRemote() error = %v", err)
	}
	client.now = func() time.Time { return time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC) }

	req, err := http.NewRequest(http.MethodGet, "https://catalog.example/iceberg/v1/warehouse/namespaces", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.authorize(context.Background(), req, nil); err != nil {
		t.Fatalf("authorize() error = %v", err)
	}
	if got, want := req.Header.Get("X-Amz-Security-Token"), "static-session"; got != want {
		t.Fatalf("X-Amz-Security-Token = %q, want %q", got, want)
	}
	if authorization := req.Header.Get("Authorization"); !strings.Contains(authorization, "x-amz-security-token") {
		t.Fatalf("session token is not signed: %q", authorization)
	} else if !strings.Contains(authorization, "/glue/aws4_request") {
		t.Fatalf("configured signing service is not in credential scope: %q", authorization)
	}
}

func TestSignV4MatchesOfficialAWSVectors(t *testing.T) {
	// These values are published by the AWS SigV4 test suite and the S3 API
	// SigV4 examples. They guard the complete signature, not only formatting.
	tests := []struct {
		name                   string
		rawURL                 string
		accessKey              string
		secret                 string
		service                string
		signingTime            time.Time
		disableURIPathEscaping bool
		prepare                func(*http.Request)
		wantSignature          string
	}{
		{
			name:          "AWS test suite query value ordering",
			rawURL:        "https://example.amazonaws.com/?Param1=value2&Param1=Value1",
			accessKey:     "AKIDEXAMPLE",
			secret:        "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
			service:       "service",
			signingTime:   time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC),
			wantSignature: "eedbc4e291e521cf13422ffca22be7d2eb8146eecf653089df300a15b2382bd1",
		},
		{
			name:                   "AWS S3 get bucket lifecycle",
			rawURL:                 "https://examplebucket.s3.amazonaws.com/?lifecycle",
			accessKey:              "AKIAIOSFODNN7EXAMPLE",
			secret:                 "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
			service:                "s3",
			signingTime:            time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC),
			disableURIPathEscaping: true,
			prepare: func(req *http.Request) {
				req.Header.Set("X-Amz-Content-Sha256", sha256Hex(nil))
			},
			wantSignature: "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, test.rawURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			if test.prepare != nil {
				test.prepare(req)
			}
			signer := v4.NewSigner(func(options *v4.SignerOptions) {
				options.DisableURIPathEscaping = test.disableURIPathEscaping
			})
			err = signV4(
				context.Background(),
				signer,
				aws.Credentials{AccessKeyID: test.accessKey, SecretAccessKey: test.secret},
				req,
				nil,
				test.service,
				"us-east-1",
				test.signingTime,
			)
			if err != nil {
				t.Fatalf("signV4() error = %v", err)
			}
			if got := signatureFromAuthorization(req.Header.Get("Authorization")); got != test.wantSignature {
				t.Fatalf("signature = %q, want %q; Authorization=%q", got, test.wantSignature, req.Header.Get("Authorization"))
			}
		})
	}
}

func signatureFromAuthorization(value string) string {
	const marker = "Signature="
	index := strings.Index(value, marker)
	if index < 0 {
		return ""
	}
	return value[index+len(marker):]
}

func TestCanonicalQueryUsesAWSRFC3986Encoding(t *testing.T) {
	special := " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~"
	got := canonicalQuery(url.Values{"prefix": []string{special}})
	want := "prefix=%20%21%22%23%24%25%26%27%28%29%2A%2B%2C-.%2F0123456789%3A%3B%3C%3D%3E%3F%40ABCDEFGHIJKLMNOPQRSTUVWXYZ%5B%5C%5D%5E_%60abcdefghijklmnopqrstuvwxyz%7B%7C%7D~"
	if got != want {
		t.Fatalf("canonicalQuery() = %q, want %q", got, want)
	}

	got = canonicalQuery(url.Values{"z": []string{"last"}, "ሴ": []string{"bar"}, "Param": []string{"value2", "Value1"}})
	want = "%E1%88%B4=bar&Param=Value1&Param=value2&z=last"
	if got != want {
		t.Fatalf("canonicalQuery() encoded ordering = %q, want %q", got, want)
	}
}

func TestRemotePathModeAndSegmentEscaping(t *testing.T) {
	tests := []struct {
		name     string
		pathMode string
		wantPath string
	}{
		{
			name:     "native warehouse mode is default",
			pathMode: "",
			wantPath: "/iceberg/v1/warehouse%2Fprod%20%2B%25/namespaces/team%2Fone%20space/tables",
		},
		{
			name:     "Apache standard mode is explicit",
			pathMode: appconfig.IcebergCatalogPathModeStandard,
			wantPath: "/iceberg/v1/namespaces/team%2Fone%20space/tables",
		},
		{
			name:     "AWS Glue catalog prefix",
			pathMode: appconfig.IcebergCatalogPathModeGlue,
			wantPath: "/iceberg/v1/catalogs/warehouse%2Fprod%20%2B%25/namespaces/team%2Fone%20space/tables",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requestPath := make(chan string, 1)
			authorization := make(chan string, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requestPath <- r.URL.EscapedPath()
				authorization <- r.Header.Get("Authorization")
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"metadata":{},"metadata-location":"s3://bucket/table/metadata.json"}`))
			}))
			defer server.Close()

			client, err := newRemote(tokenRemoteConfig(server.URL+"/iceberg/v1", test.pathMode))
			if err != nil {
				t.Fatalf("newRemote() error = %v", err)
			}
			_, err = client.createTable(context.Background(), "warehouse/prod +%", "team/one space", map[string]any{"name": "table"})
			if err != nil {
				t.Fatalf("createTable() error = %v", err)
			}
			if got := <-requestPath; got != test.wantPath {
				t.Fatalf("request path = %q, want %q", got, test.wantPath)
			}
			if got, want := <-authorization, "Bearer catalog-token"; got != want {
				t.Fatalf("Authorization = %q, want %q", got, want)
			}
		})
	}
}

func TestRemoteNeverRetriesByResponseTextOrRedirect(t *testing.T) {
	t.Run("route error text", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"No route for request","type":"BadRequestException","code":400}}`))
		}))
		defer server.Close()

		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeWarehouse))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "warehouse", "namespace")
		if remoteStatus(err) != http.StatusBadRequest {
			t.Fatalf("createNamespace() error = %v, want remote status 400", err)
		}
		if got := requests.Load(); got != 1 {
			t.Fatalf("request count = %d, want 1", got)
		}
	})

	t.Run("redirect", func(t *testing.T) {
		var sourceRequests atomic.Int32
		var targetRequests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/target" {
				targetRequests.Add(1)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			sourceRequests.Add(1)
			w.Header().Set("Location", "/target")
			w.WriteHeader(http.StatusTemporaryRedirect)
		}))
		defer server.Close()

		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeWarehouse))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "warehouse", "namespace")
		if remoteStatus(err) != http.StatusTemporaryRedirect {
			t.Fatalf("createNamespace() error = %v, want remote status 307", err)
		}
		if sourceRequests.Load() != 1 || targetRequests.Load() != 0 {
			t.Fatalf("redirect requests = source:%d target:%d, want 1/0", sourceRequests.Load(), targetRequests.Load())
		}
	})
}

func TestRemoteCatalogFailureClassification(t *testing.T) {
	t.Run("transport failure is an internal gateway failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		server.Close()
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		if !errors.Is(err, ErrRemoteCatalog) {
			t.Fatalf("transport error = %v, want ErrRemoteCatalog", err)
		}
		if _, _, _, ok := RemoteErrorDetails(err); ok {
			t.Fatalf("transport error was misclassified as a remote protocol response: %v", err)
		}
	})

	t.Run("service unavailable remains 503", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "busy")
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		status, kind, message, ok := RemoteErrorDetails(err)
		if !ok || status != http.StatusServiceUnavailable || kind != "" || message != "" {
			t.Fatalf("RemoteErrorDetails() = (%d,%q,%q,%v), error=%v", status, kind, message, ok, err)
		}
	})

	t.Run("oversized success response is an internal gateway failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"metadata":{"large":"`+strings.Repeat("x", 128)+`"}}`)
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		client.responseLimit = 64
		_, err = client.loadTable(context.Background(), "ignored", "namespace", "table")
		if !errors.Is(err, ErrRemoteCatalog) || !strings.Contains(err.Error(), "exceeds 64 bytes") {
			t.Fatalf("oversized response error = %v, want bounded ErrRemoteCatalog", err)
		}
	})

	t.Run("oversized error response preserves upstream status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, strings.Repeat("x", int(remoteErrorLimit)+1))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		status, kind, message, ok := RemoteErrorDetails(err)
		if !ok || status != http.StatusServiceUnavailable || kind != "" || message != "" || errors.Is(err, ErrRemoteCatalog) {
			t.Fatalf("oversized error response details = (%d,%q,%q,%v), error=%v", status, kind, message, ok, err)
		}
	})

	t.Run("unreadable error response preserves upstream status", func(t *testing.T) {
		client, err := newRemote(tokenRemoteConfig("https://catalog.example/v1", appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		client.client.Transport = icebergRoundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     make(http.Header),
				Body:       icebergFailingResponseBody{err: errors.New("upstream body reset")},
			}, nil
		})
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		status, kind, message, ok := RemoteErrorDetails(err)
		if !ok || status != http.StatusServiceUnavailable || kind != "" || message != "" || errors.Is(err, ErrRemoteCatalog) {
			t.Fatalf("unreadable error response details = (%d,%q,%q,%v), error=%v", status, kind, message, ok, err)
		}
	})
}

func TestRemoteLifecycleQueries(t *testing.T) {
	type requestRecord struct {
		method   string
		path     string
		rawQuery string
	}
	records := make(chan requestRecord, 5)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		records <- requestRecord{method: r.Method, path: r.URL.EscapedPath(), rawQuery: r.URL.RawQuery}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/tables") {
			_, _ = w.Write([]byte(`{"identifiers":[]}`))
			return
		}
		_, _ = w.Write([]byte(`{"metadata":{},"metadata-location":"s3://bucket/table/metadata.json"}`))
	}))
	defer server.Close()

	client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.loadTable(context.Background(), "ignored", "namespace", "table"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.listTablesPage(context.Background(), "ignored", "namespace", "next token+", 25); err != nil {
		t.Fatal(err)
	}
	if err := client.dropTable(context.Background(), "ignored", "namespace", "table", false); err != nil {
		t.Fatal(err)
	}
	if err := client.dropTable(context.Background(), "ignored", "namespace", "table", true); err != nil {
		t.Fatal(err)
	}

	wants := []requestRecord{
		{method: http.MethodGet, path: "/namespaces/namespace/tables/table", rawQuery: "snapshots=all"},
		{method: http.MethodGet, path: "/namespaces/namespace/tables", rawQuery: "pageSize=25&pageToken=next%20token%2B"},
		{method: http.MethodDelete, path: "/namespaces/namespace/tables/table", rawQuery: ""},
		{method: http.MethodDelete, path: "/namespaces/namespace/tables/table", rawQuery: "purgeRequested=true"},
	}
	for _, want := range wants {
		if got := <-records; got != want {
			t.Fatalf("request = %#v, want %#v", got, want)
		}
	}
}

func TestRemoteResponseHandling(t *testing.T) {
	t.Run("metadata larger than legacy eight MiB limit streams successfully", func(t *testing.T) {
		const metadataSize = (8 << 20) + 1024
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"metadata":{"large":"`))
			_, _ = io.WriteString(w, strings.Repeat("x", metadataSize))
			_, _ = w.Write([]byte(`"},"metadata-location":"s3://bucket/table/metadata.json"}`))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		result, err := client.loadTable(context.Background(), "ignored", "namespace", "table")
		if err != nil {
			t.Fatal(err)
		}
		metadata, _ := result["metadata"].(map[string]any)
		if got, _ := metadata["large"].(string); len(got) != metadataSize {
			t.Fatalf("large metadata length = %d, want %d", len(got), metadataSize)
		}
	})

	t.Run("streaming response limit is enforced", func(t *testing.T) {
		var result map[string]any
		err := decodeRemoteSuccessReader("application/json", strings.NewReader(`{"large":"`+strings.Repeat("x", 64)+`"}`), &result, 32)
		if err == nil || !strings.Contains(err.Error(), "exceeds 32 bytes") {
			t.Fatalf("decodeRemoteSuccessReader() error = %v, want bounded response error", err)
		}
	})

	t.Run("large integers remain exact", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/vnd.apache.iceberg+json")
			_, _ = w.Write([]byte(`{"metadata":{"snapshot-id":9007199254740993}}`))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		result, err := client.loadTable(context.Background(), "ignored", "namespace", "table")
		if err != nil {
			t.Fatal(err)
		}
		metadata, _ := result["metadata"].(map[string]any)
		if got, ok := metadata["snapshot-id"].(json.Number); !ok || got.String() != "9007199254740993" {
			t.Fatalf("snapshot-id = %#v, want exact json.Number", metadata["snapshot-id"])
		}
	})

	t.Run("valid Iceberg error envelope", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte("{\"error\":{\"message\":\"already\\nexists\",\"type\":\"AlreadyExistsException\",\"code\":409}}"))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		var remote *remoteError
		if !errors.As(err, &remote) || remote.Status != http.StatusConflict || remote.Type != "AlreadyExistsException" || remote.Message != "already exists" {
			t.Fatalf("error = %#v, want sanitized Iceberg 409 envelope", err)
		}
		status, kind, message, ok := RemoteErrorDetails(fmt.Errorf("wrapped: %w", err))
		if !ok || status != http.StatusConflict || kind != "AlreadyExistsException" || message != "already exists" {
			t.Fatalf("RemoteErrorDetails() = (%d,%q,%q,%v)", status, kind, message, ok)
		}
	})

	t.Run("untrusted body is not exposed", func(t *testing.T) {
		const secretBody = "upstream debug dump: secret-token-value"
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(secretBody))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		err = client.createNamespace(context.Background(), "ignored", "namespace")
		if remoteStatus(err) != http.StatusInternalServerError {
			t.Fatalf("remoteStatus(error) = %d, want 500", remoteStatus(err))
		}
		if strings.Contains(fmt.Sprint(err), secretBody) || strings.Contains(fmt.Sprint(err), "secret-token-value") {
			t.Fatalf("error leaked untrusted response body: %v", err)
		}
	})

	t.Run("non JSON success is rejected without echoing body", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>secret-token-value</html>"))
		}))
		defer server.Close()
		client, err := newRemote(tokenRemoteConfig(server.URL, appconfig.IcebergCatalogPathModeStandard))
		if err != nil {
			t.Fatal(err)
		}
		_, err = client.loadTable(context.Background(), "ignored", "namespace", "table")
		if err == nil || strings.Contains(err.Error(), "secret-token-value") {
			t.Fatalf("loadTable() error = %v, want safe non-JSON error", err)
		}
	})
}
