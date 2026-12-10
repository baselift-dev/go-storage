package storage

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

type nullableObjectRow struct{}

func (nullableObjectRow) Scan(dest ...any) error {
	*(dest[0].(*string)) = "object-id"
	*(dest[1].(*string)) = "bucket"
	*(dest[2].(*string)) = "legacy.txt"
	*(dest[3].(*[]byte)) = nil
	*(dest[4].(*[]byte)) = nil
	*(dest[5].(*pgtype.Text)) = pgtype.Text{}
	*(dest[6].(*pgtype.Timestamptz)) = pgtype.Timestamptz{}
	*(dest[7].(*pgtype.Timestamptz)) = pgtype.Timestamptz{}
	return nil
}

func TestScanObjectAcceptsNativeNullableLegacyColumns(t *testing.T) {
	var object Object
	if err := scanObject(nullableObjectRow{}, &object); err != nil {
		t.Fatal(err)
	}
	if object.ID != "object-id" || object.BucketID != "bucket" || object.Name != "legacy.txt" || object.Version != "" {
		t.Fatalf("legacy object = %#v", object)
	}
	if object.Metadata == nil || object.UserMetadata == nil || !object.CreatedAt.IsZero() || !object.UpdatedAt.IsZero() {
		t.Fatalf("nullable fields were not normalized: %#v", object)
	}
}
