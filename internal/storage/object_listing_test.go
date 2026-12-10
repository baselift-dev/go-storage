package storage

import (
	"errors"
	"testing"
	"time"
)

func TestNormalizeObjectListV1Prefix(t *testing.T) {
	tests := map[string]string{
		"":              "",
		"folder":        "folder/",
		"folder/":       "folder/",
		"folder/nested": "folder/nested/",
	}
	for input, expected := range tests {
		if actual := normalizeObjectListV1Prefix(input); actual != expected {
			t.Errorf("normalizeObjectListV1Prefix(%q) = %q, want %q", input, actual, expected)
		}
	}
}

func TestObjectListCursorUsesNativeContinuationTokenFormat(t *testing.T) {
	cursor := objectListCursor{
		StartAfter:      "folder/name",
		SortOrder:       "desc",
		SortColumn:      "created_at",
		SortColumnAfter: "2026-09-06T07:08:09.123Z",
	}
	encoded, err := encodeObjectListCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	const expected = "bDpmb2xkZXIvbmFtZQpvOmRlc2MKYzpjcmVhdGVkX2F0CmE6MjAyNi0wOS0wNlQwNzowODowOS4xMjNa"
	if encoded != expected {
		t.Fatalf("encodeObjectListCursor() = %q, want native vector %q", encoded, expected)
	}
	decoded, err := decodeObjectListCursor(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded != cursor {
		t.Fatalf("decodeObjectListCursor() = %#v, want %#v", decoded, cursor)
	}
}

func TestObjectListCursorRejectsMalformedValues(t *testing.T) {
	for _, encoded := range []string{"", "not-base64!", "eDp1bmtub3du", "bDoKbmFtZQ=="} {
		if _, err := decodeObjectListCursor(encoded); !errors.Is(err, ErrInvalidObjectListCursor) {
			t.Errorf("decodeObjectListCursor(%q) error = %v, want ErrInvalidObjectListCursor", encoded, err)
		}
	}
	if _, err := encodeObjectListCursor(objectListCursor{StartAfter: "line\nbreak"}); !errors.Is(err, ErrInvalidObjectListCursor) {
		t.Fatalf("encodeObjectListCursor(newline) error = %v, want ErrInvalidObjectListCursor", err)
	}
}

func TestObjectListCursorTimeMatchesJavaScriptISOPrecision(t *testing.T) {
	value := time.Date(2026, 9, 6, 7, 8, 9, 123987654, time.FixedZone("offset", 2*60*60))
	if actual := objectListCursorTime(value); actual != "2026-09-06T05:08:09.123Z" {
		t.Fatalf("objectListCursorTime() = %q", actual)
	}
}
