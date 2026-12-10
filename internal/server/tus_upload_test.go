package server

import "testing"

func TestNormalizeTusCacheControlMatchesNative(t *testing.T) {
	for input, want := range map[string]string{
		"":     "no-cache",
		"abc":  "no-cache",
		"60":   "max-age=60",
		"-1":   "max-age=-1",
		" 60 ": "no-cache",
	} {
		if got := normalizeTusCacheControl(input); got != want {
			t.Fatalf("normalizeTusCacheControl(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestParseTusUserMetadata(t *testing.T) {
	got := parseTusUserMetadata(map[string]string{"metadata": `{"owner":"alice","n":2}`})
	if got["owner"] != "alice" || got["n"] != float64(2) {
		t.Fatalf("metadata = %#v", got)
	}
	got = parseTusUserMetadata(map[string]string{"userMetadata": `{"owner":"fallback"}`})
	if got["owner"] != "fallback" {
		t.Fatalf("fallback metadata = %#v", got)
	}
	if got := parseTusUserMetadata(map[string]string{"metadata": `{invalid`}); got != nil {
		t.Fatalf("malformed metadata = %#v", got)
	}
}
