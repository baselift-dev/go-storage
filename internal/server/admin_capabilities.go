package server

import "github.com/zhangjunzhao/go-storage/internal/database"

const (
	nativeListV2MigrationRank         = 36
	nativeIcebergCatalogMigrationRank = 38
)

// nativeTenantMigrationOrder mirrors ../storage's DBMigration registry. The
// Admin API derives capabilities from the tenant's applied migration, rather
// than from process feature flags. Keep unknown migration names conservative:
// upstream compares an unknown registry entry as unsupported as well.
var nativeTenantMigrationOrder = [...]string{
	"create-migrations-table",
	"initialmigration",
	"storage-schema",
	"pathtoken-column",
	"add-migrations-rls",
	"add-size-functions",
	"change-column-name-in-get-size",
	"add-rls-to-buckets",
	"add-public-to-buckets",
	"fix-search-function",
	"search-files-search-function",
	"add-trigger-to-auto-update-updated_at-column",
	"add-automatic-avif-detection-flag",
	"add-bucket-custom-limits",
	"use-bytes-for-max-size",
	"add-can-insert-object-function",
	"add-version",
	"drop-owner-foreign-key",
	"add_owner_id_column_deprecate_owner",
	"alter-default-value-objects-id",
	"list-objects-with-delimiter",
	"s3-multipart-uploads",
	"s3-multipart-uploads-big-ints",
	"optimize-search-function",
	"operation-function",
	"custom-metadata",
	"objects-prefixes",
	"search-v2",
	"object-bucket-name-sorting",
	"create-prefixes",
	"update-object-levels",
	"objects-level-index",
	"backward-compatible-index-on-objects",
	"backward-compatible-index-on-prefixes",
	"optimize-search-function-v1",
	"add-insert-trigger-prefixes",
	"optimise-existing-functions",
	"add-bucket-name-length-trigger",
	"iceberg-catalog-flag-on-buckets",
	"add-search-v2-sort-support",
	"fix-prefix-race-conditions-optimized",
	"add-object-level-update-trigger",
	"rollback-prefix-triggers",
	"fix-object-level",
	"vector-bucket-type",
	"vector-buckets",
	"buckets-objects-grants",
	"iceberg-table-metadata",
	"iceberg-catalog-ids",
	"buckets-objects-grants-postgres",
	"search-v2-optimised",
	"index-backward-compatible-search",
	"drop-not-used-indexes-and-functions",
	"drop-index-lower-name",
	"drop-index-object-level",
	"prevent-direct-deletes",
	"fix-optimized-search-function",
	"s3-multipart-uploads-metadata",
	"operation-ergonomics",
	"drop-unused-functions",
	"optimize-existing-functions-again",
}

var nativeTenantMigrationRanks = func() map[string]int {
	ranks := make(map[string]int, len(nativeTenantMigrationOrder))
	for rank, name := range nativeTenantMigrationOrder {
		ranks[name] = rank
	}
	return ranks
}()

func adminTenantCapabilities(version, status *string) map[string]bool {
	capabilities := map[string]bool{
		"list_V2":         false,
		"iceberg_catalog": false,
	}
	if version == nil {
		return capabilities
	}

	// Unlike native's ordered migration names, Go bootstrap markers are also
	// written while a retry is FAILED/PENDING. Every completed Go generation
	// that contained these features advertises them during a progressive fleet
	// upgrade; a failed/pending marker never does. Keep this explicit rather
	// than treating arbitrary future go-storage-bootstrap-* names as capable.
	if *version == "go-storage-bootstrap-v7" ||
		*version == "go-storage-bootstrap-v8" ||
		*version == "go-storage-bootstrap-v9" ||
		*version == "go-storage-bootstrap-v10" ||
		*version == database.CurrentBootstrapVersion {
		completed := status != nil && *status == "COMPLETED"
		capabilities["list_V2"] = completed
		capabilities["iceberg_catalog"] = completed
		return capabilities
	}

	rank, known := nativeTenantMigrationRanks[*version]
	if !known {
		return capabilities
	}
	capabilities["list_V2"] = rank >= nativeListV2MigrationRank
	capabilities["iceberg_catalog"] = rank >= nativeIcebergCatalogMigrationRank
	return capabilities
}
