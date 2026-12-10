package server

import (
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestAdminTenantCapabilitiesFollowNativeMigrationRegistry(t *testing.T) {
	completed := "COMPLETED"
	failed := "FAILED"
	pending := "PENDING"
	tests := []struct {
		name    string
		version *string
		status  *string
		listV2  bool
		iceberg bool
	}{
		{name: "missing migration"},
		{name: "unknown migration", version: stringPointer("future-unknown")},
		{name: "before list v2", version: stringPointer("add-insert-trigger-prefixes")},
		{name: "list v2 threshold", version: stringPointer("optimise-existing-functions"), listV2: true},
		{name: "before iceberg", version: stringPointer("add-bucket-name-length-trigger"), listV2: true},
		{name: "iceberg threshold", version: stringPointer("iceberg-catalog-flag-on-buckets"), listV2: true, iceberg: true},
		{name: "latest native", version: stringPointer("optimize-existing-functions-again"), listV2: true, iceberg: true},
		{name: "completed go v7 bootstrap", version: stringPointer("go-storage-bootstrap-v7"), status: &completed, listV2: true, iceberg: true},
		{name: "completed go v8 bootstrap", version: stringPointer("go-storage-bootstrap-v8"), status: &completed, listV2: true, iceberg: true},
		{name: "completed go v9 bootstrap", version: stringPointer("go-storage-bootstrap-v9"), status: &completed, listV2: true, iceberg: true},
		{name: "completed go v10 bootstrap", version: stringPointer("go-storage-bootstrap-v10"), status: &completed, listV2: true, iceberg: true},
		{name: "completed current go bootstrap", version: stringPointer(database.CurrentBootstrapVersion), status: &completed, listV2: true, iceberg: true},
		{name: "failed historical go bootstrap", version: stringPointer("go-storage-bootstrap-v7"), status: &failed},
		{name: "pending historical go bootstrap", version: stringPointer("go-storage-bootstrap-v8"), status: &pending},
		{name: "failed current go bootstrap", version: stringPointer(database.CurrentBootstrapVersion), status: &failed},
		{name: "future go bootstrap remains conservative", version: stringPointer("go-storage-bootstrap-v99"), status: &completed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := adminTenantCapabilities(tt.version, tt.status)
			if got["list_V2"] != tt.listV2 || got["iceberg_catalog"] != tt.iceberg || len(got) != 2 {
				t.Fatalf("capabilities = %#v, want list_V2=%v iceberg_catalog=%v", got, tt.listV2, tt.iceberg)
			}
		})
	}
}

func stringPointer(value string) *string { return &value }
