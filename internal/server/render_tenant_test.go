package server

import (
	"net/http/httptest"
	"testing"
)

// imgproxy fetches the render source without the gateway's X-Forwarded-Host. The tenant named on
// the signed source URL must be accepted there, and nowhere else.
func TestRenderSourceTenantOnlyForSignedDownloads(t *testing.T) {
	cases := []struct {
		method, target, want string
	}{
		{"GET", "/object/sign/private-files/u/img.png?token=abc&tenant=proja", "proja"},
		{"HEAD", "/object/sign/private-files/u/img.png?tenant=proj_b-1&token=abc", "proj_b-1"},
		{"GET", "/object/sign/private-files/u/img.png?tenant=proja", ""},                    // no token: nothing to verify the tenant with
		{"GET", "/object/authenticated/private-files/u/img.png?token=abc&tenant=proja", ""}, // other routes keep needing the host
		{"POST", "/object/sign/private-files/u/img.png?token=abc&tenant=proja", ""},
		{"GET", "/object/sign/private-files/u/img.png?token=abc&tenant=../x", ""},
		{"GET", "/object/sign/private-files/u/img.png?token=abc&tenant=", ""},
		{"GET", "/object/sign/private-files/u/img.png?token=abc", ""},
	}
	for _, c := range cases {
		r := httptest.NewRequest(c.method, c.target, nil)
		if got := renderSourceTenant(r); got != c.want {
			t.Errorf("%s %s: got %q, want %q", c.method, c.target, got, c.want)
		}
	}
}
