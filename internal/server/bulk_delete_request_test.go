package server

import (
	"encoding/json"
	"testing"
)

func TestBulkDeleteRequestEntryAcceptsNativeShapes(t *testing.T) {
	var plain bulkDeleteRequestEntry
	if err := json.Unmarshal([]byte(`"folder/a.txt"`), &plain); err != nil || plain.Path != "folder/a.txt" || plain.VersionID != nil {
		t.Fatalf("plain entry = %#v, %v", plain, err)
	}
	var pinned bulkDeleteRequestEntry
	if err := json.Unmarshal([]byte(`{"path":"folder/b.txt","versionId":"version-1"}`), &pinned); err != nil || pinned.Path != "folder/b.txt" || pinned.VersionID == nil || *pinned.VersionID != "version-1" {
		t.Fatalf("pinned entry = %#v, %v", pinned, err)
	}
}

func TestBulkDeleteRequestEntryRejectsNonNativeShapes(t *testing.T) {
	for _, raw := range []string{
		`null`,
		`42`,
		`{"path":"a"}`,
		`{"path":"a","versionId":1}`,
		`{"path":"a","versionId":"v","extra":true}`,
	} {
		var entry bulkDeleteRequestEntry
		if err := json.Unmarshal([]byte(raw), &entry); err == nil {
			t.Errorf("accepted %s as %#v", raw, entry)
		}
	}
}
