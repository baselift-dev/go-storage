package storage

import (
	"testing"
	"time"
)

func TestCopyConditionsMatchContentETagAndDates(t *testing.T) {
	updated := time.Date(2026, 9, 6, 1, 2, 3, 900, time.UTC)
	object := Object{Version: "storage-version", UpdatedAt: updated, Metadata: map[string]any{"eTag": `"content-etag"`}}
	earlier := updated.Add(-time.Second)
	later := updated.Add(time.Second)
	for _, test := range []struct {
		name       string
		conditions CopyConditions
		want       bool
	}{
		{"match", CopyConditions{IfMatch: `"content-etag"`}, true},
		{"match list", CopyConditions{IfMatch: `"other", "content-etag"`}, true},
		{"match version is not etag", CopyConditions{IfMatch: `"storage-version"`}, false},
		{"none match", CopyConditions{IfNoneMatch: `"content-etag"`}, false},
		{"modified", CopyConditions{IfModifiedSince: &earlier}, true},
		{"not modified", CopyConditions{IfModifiedSince: &later}, false},
		{"unmodified", CopyConditions{IfUnmodifiedSince: &later}, true},
		{"modified after bound", CopyConditions{IfUnmodifiedSince: &earlier}, false},
		{"matching etag overrides stale unmodified date", CopyConditions{IfMatch: `"content-etag"`, IfUnmodifiedSince: &earlier}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := copyConditionsMatch(object, test.conditions); got != test.want {
				t.Fatalf("copyConditionsMatch = %v, want %v", got, test.want)
			}
		})
	}
}
