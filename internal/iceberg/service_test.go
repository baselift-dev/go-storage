package iceberg

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func TestRemoteMutationMayHaveSucceeded(t *testing.T) {
	if !remoteMutationMayHaveSucceeded(errors.New("connection reset")) {
		t.Fatal("transport error was treated as definitive")
	}
	if !remoteMutationMayHaveSucceeded(&remoteError{Status: 409}) {
		t.Fatal("409 was treated as definitive")
	}
	if !remoteMutationMayHaveSucceeded(&remoteError{Status: 503}) {
		t.Fatal("503 was treated as definitive")
	}
	if remoteMutationMayHaveSucceeded(&remoteError{Status: 400}) {
		t.Fatal("400 was treated as an ambiguous mutation")
	}
}

func TestCommitResultReflectsIntent(t *testing.T) {
	tableID := "bd7fae42-6c0f-4f1d-bd87-8286c5fcf804"
	base := tableRecord{
		RemoteTableID:    tableID,
		MetadataLocation: "s3://warehouse/metadata/v1.json",
		Metadata: map[string]any{
			"format-version": json.Number("2"),
			"table-uuid":     tableID,
			"location":       "s3://warehouse/table",
			"last-column-id": json.Number("4"),
			"properties":     map[string]any{"existing": "value"},
			"refs": map[string]any{
				"main": map[string]any{"snapshot-id": json.Number("9007199254740993"), "type": "branch"},
			},
		},
	}
	requirements := []any{
		map[string]any{"type": "assert-table-uuid", "uuid": tableID},
		map[string]any{"type": "assert-last-assigned-field-id", "last-assigned-field-id": json.Number("4")},
		map[string]any{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": json.Number("9007199254740993")},
	}
	updates := []any{
		map[string]any{"action": "set-properties", "updates": map[string]any{"owner": "storage"}},
		map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": json.Number("9007199254740995"), "type": "branch"},
	}
	remote := map[string]any{
		"metadata-location": "s3://warehouse/metadata/v2.json",
		"metadata": map[string]any{
			"format-version":  json.Number("2"),
			"table-uuid":      tableID,
			"location":        "s3://warehouse/table",
			"last-column-id":  json.Number("4"),
			"last-updated-ms": json.Number("9223372036854775807"),
			"properties":      map[string]any{"existing": "value", "owner": "storage"},
			"refs": map[string]any{
				"main": map[string]any{"snapshot-id": json.Number("9007199254740995"), "type": "branch"},
			},
		},
	}
	if !commitResultReflectsIntent(base, remote, requirements, updates) {
		t.Fatal("matching remote commit was not recognized")
	}

	wrongUUID := cloneRemoteMap(t, remote)
	wrongUUID["metadata"].(map[string]any)["table-uuid"] = "2f4618d2-39c3-4f9e-bd5f-4dc20adc6309"
	if commitResultReflectsIntent(base, wrongUUID, requirements, updates) {
		t.Fatal("different table UUID was accepted")
	}

	wrongRequirement := []any{map[string]any{"type": "assert-last-assigned-field-id", "last-assigned-field-id": json.Number("5")}}
	if commitResultReflectsIntent(base, remote, wrongRequirement, updates) {
		t.Fatal("a commit whose base requirement did not match was accepted")
	}

	missingUpdate := []any{map[string]any{"action": "set-properties", "updates": map[string]any{"owner": "someone-else"}}}
	if commitResultReflectsIntent(base, remote, requirements[:1], missingUpdate) {
		t.Fatal("an unrelated remote commit was accepted")
	}

	unknownUpdate := []any{map[string]any{"action": "future-iceberg-action"}}
	if commitResultReflectsIntent(base, remote, requirements[:1], unknownUpdate) {
		t.Fatal("an unknown update was accepted as retry evidence")
	}
}

func TestMetadataReflectsLastAddedIDsAndRemovals(t *testing.T) {
	updates := []any{
		map[string]any{"action": "add-schema", "schema": map[string]any{"schema-id": json.Number("7"), "type": "struct", "fields": []any{}}},
		map[string]any{"action": "set-current-schema", "schema-id": json.Number("-1")},
		map[string]any{"action": "remove-properties", "removals": []any{"old"}},
		map[string]any{"action": "remove-snapshots", "snapshot-ids": []any{json.Number("9007199254740993")}},
	}
	metadata := map[string]any{
		"current-schema-id": json.Number("7"),
		"schemas":           []any{map[string]any{"schema-id": json.Number("7"), "type": "struct", "fields": []any{}}},
		"properties":        map[string]any{"kept": "yes"},
		"snapshots":         []any{map[string]any{"snapshot-id": json.Number("9007199254740995")}},
	}
	if !metadataReflectsUpdates(metadata, updates) {
		t.Fatal("deterministically applied updates were not recognized")
	}
	metadata["properties"].(map[string]any)["old"] = "still-present"
	if metadataReflectsUpdates(metadata, updates) {
		t.Fatal("incomplete property removal was accepted")
	}
}

func TestTableRecordMatchesResultUsesFullProjection(t *testing.T) {
	metadata := map[string]any{"table-uuid": "table-id", "location": "s3://bucket/table", "snapshot-id": json.Number("9007199254740993")}
	result := Table{Metadata: metadata, Location: "s3://bucket/metadata/v2.json", ShardKey: "warehouse-a", RemoteNamespace: "tenant_namespace"}
	record := tableRecord{
		DataLocation:     "s3://bucket/table",
		MetadataLocation: result.Location,
		RemoteTableID:    "table-id",
		ShardKey:         result.ShardKey,
		RemoteNamespace:  result.RemoteNamespace,
		Metadata:         cloneMap(metadata),
	}
	if !tableRecordMatchesResult(record, result, result.ShardKey, result.RemoteNamespace) {
		t.Fatal("matching projection was rejected")
	}
	record.MetadataLocation = "s3://bucket/metadata/v1.json"
	if tableRecordMatchesResult(record, result, result.ShardKey, result.RemoteNamespace) {
		t.Fatal("stale metadata location was accepted")
	}
}

func TestEncodeTableProjectionRequiresRemoteIdentity(t *testing.T) {
	_, _, _, err := encodeTableProjection(Table{Metadata: map[string]any{"location": "s3://bucket/table"}})
	if err == nil {
		t.Fatal("table metadata without a UUID was accepted")
	}
}

func cloneRemoteMap(t *testing.T, value map[string]any) map[string]any {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var result map[string]any
	if err := decoder.Decode(&result); err != nil {
		t.Fatal(err)
	}
	return result
}
