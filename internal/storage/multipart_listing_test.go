package storage

import "testing"

func TestMimeTypeAllowedSupportsTypeWildcard(t *testing.T) {
	for _, test := range []struct {
		name    string
		mime    string
		allowed []string
		want    bool
	}{
		{name: "empty allow list", mime: "image/png", want: true},
		{name: "exact", mime: "image/png", allowed: []string{"image/png"}, want: true},
		{name: "type wildcard", mime: "image/webp", allowed: []string{"image/*"}, want: true},
		{name: "different type", mime: "text/plain", allowed: []string{"image/*"}, want: false},
		{name: "malformed requested mime", mime: "image", allowed: []string{"image/*"}, want: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := mimeTypeAllowed(test.mime, test.allowed); got != test.want {
				t.Fatalf("mimeTypeAllowed(%q, %v) = %v, want %v", test.mime, test.allowed, got, test.want)
			}
		})
	}
}
