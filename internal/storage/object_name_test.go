package storage

import "testing"

func TestValidateObjectNameRejectsNonCanonicalSegments(t *testing.T) {
	for _, valid := range []string{"object", "folder/object", "folder/.../object"} {
		if err := ValidateObjectName(valid); err != nil {
			t.Fatalf("valid name %q rejected: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "/object", "folder//object", "folder/./object", "folder/../object", `folder\object`, "object\x00tail"} {
		if err := ValidateObjectName(invalid); err == nil {
			t.Fatalf("invalid name %q accepted", invalid)
		}
	}
}
