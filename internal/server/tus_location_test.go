package server

import (
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/config"
)

func TestMatchTUSRoute(t *testing.T) {
	tests := []struct {
		path      string
		wantMatch bool
		wantID    string
		wantSign  bool
	}{
		{path: "/custom/resumable", wantMatch: true},
		{path: "/custom/resumable/", wantMatch: true},
		{path: "/custom/resumable/2d451f0e-1707-49ec-adbc-29d15c230148", wantMatch: true, wantID: "2d451f0e-1707-49ec-adbc-29d15c230148"},
		{path: "/custom/resumable/sign", wantMatch: true, wantSign: true},
		{path: "/custom/resumable/sign/2d451f0e-1707-49ec-adbc-29d15c230148", wantMatch: true, wantID: "2d451f0e-1707-49ec-adbc-29d15c230148", wantSign: true},
		{path: "/custom/resumable-other"},
		{path: "/custom/resumable/sign/id/extra"},
		{path: "//attacker.example/custom/resumable"},
		{path: "/custom/../custom/resumable"},
	}
	for _, test := range tests {
		t.Run(test.path, func(t *testing.T) {
			route, matched := MatchTUSRoute("/custom/resumable/", test.path)
			if matched != test.wantMatch || route.UploadID != test.wantID || route.Signed != test.wantSign {
				t.Fatalf("MatchTUSRoute = (%#v, %v), want id=%q signed=%v matched=%v", route, matched, test.wantID, test.wantSign, test.wantMatch)
			}
		})
	}
}

func TestBuildTUSLocationGolden(t *testing.T) {
	const uploadID = "2d451f0e-1707-49ec-adbc-29d15c230148"
	tests := []struct {
		name    string
		cfg     config.Config
		url     string
		headers map[string]string
		signed  bool
		want    string
	}{
		{
			name: "native default is absolute",
			cfg:  config.Config{},
			url:  "http://storage.internal/upload/resumable",
			want: "http://storage.internal/upload/resumable/" + uploadID,
		},
		{
			name: "public URL overrides request origin but not path",
			cfg: config.Config{
				TUSURLPath:       "/custom/resumable",
				StoragePublicURL: "http://cdn.example.test:8443/a/path/is/ignored",
			},
			url:     "https://internal.invalid/custom/resumable/sign",
			headers: map[string]string{"X-Forwarded-Host": "proxy.invalid", "X-Forwarded-Proto": "https"},
			signed:  true,
			want:    "http://cdn.example.test:8443/custom/resumable/sign/" + uploadID,
		},
		{
			name: "production forces HTTPS over public URL",
			cfg: config.Config{
				StoragePublicURL: "http://cdn.example.test:8080",
				IsProduction:     true,
			},
			url:  "http://internal.invalid/upload/resumable",
			want: "https://cdn.example.test:8080/upload/resumable/" + uploadID,
		},
		{
			name: "forwarded prefix host protocol and nonstandard port",
			cfg: config.Config{
				RequestAllowXForwardedPath: true,
			},
			url: "http://internal.invalid/upload/resumable/sign",
			headers: map[string]string{
				"X-Forwarded-Prefix": "/gateway/storage///",
				"X-Forwarded-Proto":  "https",
				"X-Forwarded-Host":   "public.example.test:9000",
				"X-Forwarded-Port":   "9443",
			},
			signed: true,
			want:   "https://public.example.test:9443/gateway/storage/upload/resumable/sign/" + uploadID,
		},
		{
			name: "first forwarded host is used and standard port is not appended",
			cfg:  config.Config{},
			url:  "http://internal.invalid/upload/resumable",
			headers: map[string]string{
				"X-Forwarded-Host": "public.example.test, proxy.internal",
				"X-Forwarded-Port": "443",
			},
			want: "http://public.example.test/upload/resumable/" + uploadID,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest("POST", test.url, nil)
			for name, value := range test.headers {
				request.Header.Set(name, value)
			}
			got, err := BuildTUSLocation(test.cfg, request, uploadID, test.signed)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("Location = %q, want %q", got, test.want)
			}
			parsed, err := url.Parse(got)
			if err != nil || !parsed.IsAbs() || parsed.Host == "" {
				t.Fatalf("Location is not absolute: %q (%v)", got, err)
			}
		})
	}
}

func TestBuildTUSLocationRejectsUnsafeInputs(t *testing.T) {
	const uploadID = "2d451f0e-1707-49ec-adbc-29d15c230148"
	tests := []struct {
		name     string
		cfg      config.Config
		uploadID string
		headers  map[string]string
	}{
		{name: "network path config", cfg: config.Config{TUSURLPath: "//attacker.example/upload"}},
		{name: "invalid configured public URL", cfg: config.Config{StoragePublicURL: "javascript://attacker.example"}},
		{name: "network path forwarded prefix", cfg: config.Config{RequestAllowXForwardedPath: true}, headers: map[string]string{"X-Forwarded-Prefix": "//attacker.example"}},
		{name: "CRLF forwarded prefix", cfg: config.Config{RequestAllowXForwardedPath: true}, headers: map[string]string{"X-Forwarded-Prefix": "/edge\r\nLocation: https://attacker.example"}},
		{name: "dot segment forwarded prefix", cfg: config.Config{RequestAllowXForwardedPath: true}, headers: map[string]string{"X-Forwarded-Prefix": "/edge/../escape"}},
		{name: "invalid forwarded host", headers: map[string]string{"X-Forwarded-Host": "attacker.example/path"}},
		{name: "invalid forwarded port", headers: map[string]string{"X-Forwarded-Host": "storage.example.test", "X-Forwarded-Port": "65536"}},
		{name: "path-shaped upload ID", uploadID: "../escape"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest("POST", "http://storage.internal/upload/resumable", nil)
			for name, value := range test.headers {
				request.Header[name] = []string{value}
			}
			id := test.uploadID
			if id == "" {
				id = uploadID
			}
			if got, err := BuildTUSLocation(test.cfg, request, id, false); err == nil {
				t.Fatalf("BuildTUSLocation accepted unsafe input and returned %q", got)
			}
		})
	}
}
