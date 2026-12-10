package server

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestOptionalFileSizeAcceptsNativeRepresentations(t *testing.T) {
	for _, test := range []struct {
		name  string
		raw   string
		value *int64
	}{
		{name: "integer", raw: `123`, value: pointerToInt64(123)},
		{name: "zero", raw: `0`, value: pointerToInt64(0)},
		{name: "decimal unit", raw: `"1.5MB"`, value: pointerToInt64(1_500_000)},
		{name: "case insensitive", raw: `"2kb"`, value: pointerToInt64(2_000)},
		{name: "null", raw: `null`, value: nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			var parsed optionalFileSize
			if err := json.Unmarshal([]byte(test.raw), &parsed); err != nil {
				t.Fatal(err)
			}
			if !parsed.Set {
				t.Fatal("field was not marked as present")
			}
			if (parsed.Value == nil) != (test.value == nil) || parsed.Value != nil && *parsed.Value != *test.value {
				t.Fatalf("value = %v, want %v", parsed.Value, test.value)
			}
		})
	}
}

func TestOptionalFileSizeRejectsInvalidRepresentations(t *testing.T) {
	for _, raw := range []string{`-1`, `1.5`, `"10MiB"`, `"MB"`, `true`, `[]`} {
		var parsed optionalFileSize
		if err := json.Unmarshal([]byte(raw), &parsed); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}

func TestOptionalFieldsDistinguishMissingAndNull(t *testing.T) {
	var missing struct {
		Limit optionalFileSize  `json:"file_size_limit"`
		MIME  optionalMimeTypes `json:"allowed_mime_types"`
	}
	if err := json.Unmarshal([]byte(`{}`), &missing); err != nil {
		t.Fatal(err)
	}
	if missing.Limit.Set || missing.MIME.Set {
		t.Fatal("missing fields were marked present")
	}

	var cleared struct {
		Limit optionalFileSize  `json:"file_size_limit"`
		MIME  optionalMimeTypes `json:"allowed_mime_types"`
	}
	if err := json.Unmarshal([]byte(`{"file_size_limit":null,"allowed_mime_types":null}`), &cleared); err != nil {
		t.Fatal(err)
	}
	if !cleared.Limit.Set || cleared.Limit.Value != nil || !cleared.MIME.Set || cleared.MIME.Value != nil {
		t.Fatalf("explicit null was not preserved: %#v", cleared)
	}
}

func pointerToInt64(value int64) *int64 { return &value }

func TestParseBucketListOptions(t *testing.T) {
	request := httptest.NewRequest("GET", "/bucket?search=cat&sortColumn=name&sortOrder=DESC&limit=2&offset=1", nil)
	options, err := parseBucketListOptions(request)
	if err != nil {
		t.Fatal(err)
	}
	if options.Search != "cat" || options.SortColumn != "name" || options.SortOrder != "desc" || options.Limit == nil || *options.Limit != 2 || options.Offset == nil || *options.Offset != 1 {
		t.Fatalf("options = %#v", options)
	}
	for _, target := range []string{
		"/bucket?sortColumn=owner",
		"/bucket?sortOrder=sideways",
		"/bucket?limit=0",
		"/bucket?offset=-1",
	} {
		if _, err := parseBucketListOptions(httptest.NewRequest("GET", target, nil)); err == nil {
			t.Fatalf("accepted invalid query %q", target)
		}
	}
}

func TestOmitBucketTypeForLegacyClients(t *testing.T) {
	for _, test := range []struct {
		xClientInfo string
		userAgent   string
		omit        bool
	}{
		{xClientInfo: "supabase-py/2.17.3", omit: true},
		{xClientInfo: "supabase-py/2.18.0", omit: false},
		{userAgent: "storage3 v0.11.9", omit: true},
		{userAgent: "storage3 v0.12.1", omit: false},
		{userAgent: "Mozilla/5.0", omit: false},
	} {
		request := httptest.NewRequest("GET", "/bucket", nil)
		request.Header.Set("X-Client-Info", test.xClientInfo)
		request.Header.Set("User-Agent", test.userAgent)
		if got := omitBucketTypeForLegacyClient(request); got != test.omit {
			t.Fatalf("omit(%q, %q) = %v, want %v", test.xClientInfo, test.userAgent, got, test.omit)
		}
	}
}
