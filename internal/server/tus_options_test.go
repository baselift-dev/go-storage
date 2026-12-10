package server

import (
	"net/http"
	"testing"
)

func TestWriteTUSOptionsHeadersMatchesNativePreflightAndSupportedExtensions(t *testing.T) {
	header := make(http.Header)
	writeTUSOptionsHeaders(header, 524288000)

	expected := map[string]string{
		"Access-Control-Allow-Headers":  "Authorization, Content-Type, Location, Tus-Extension, Tus-Max-Size, Tus-Resumable, Tus-Version, Upload-Concat, Upload-Defer-Length, Upload-Length, Upload-Metadata, Upload-Offset, X-HTTP-Method-Override, X-Requested-With, X-Forwarded-Host, X-Forwarded-Proto, Forwarded, Authorization, X-Upsert, Upload-Expires, ApiKey, x-signature",
		"Access-Control-Allow-Methods":  "POST, HEAD, PATCH, OPTIONS, DELETE",
		"Access-Control-Allow-Origin":   "*",
		"Access-Control-Expose-Headers": "Authorization, Content-Type, Location, Tus-Extension, Tus-Max-Size, Tus-Resumable, Tus-Version, Upload-Concat, Upload-Defer-Length, Upload-Length, Upload-Metadata, Upload-Offset, X-HTTP-Method-Override, X-Requested-With, X-Forwarded-Host, X-Forwarded-Proto, Forwarded,",
		"Access-Control-Max-Age":        "86400",
		"Tus-Resumable":                 "1.0.0",
		"Tus-Version":                   "1.0.0",
		"Tus-Extension":                 "creation,creation-with-upload,termination,expiration",
		"Tus-Max-Size":                  "524288000",
	}
	for name, want := range expected {
		if got := header.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
}

func TestWriteTUSOptionsHeadersOmitsUnboundedMaxSize(t *testing.T) {
	header := http.Header{"Tus-Max-Size": []string{"stale"}}
	writeTUSOptionsHeaders(header, 0)
	if got := header.Get("Tus-Max-Size"); got != "" {
		t.Fatalf("Tus-Max-Size = %q, want omitted", got)
	}
}
