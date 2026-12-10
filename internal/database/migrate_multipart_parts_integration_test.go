package database

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestBootstrapRepairsMultipartPartsCreatedAtIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	bucket := "parts-created-at-" + uuid.NewString()
	uploadID := "upload-" + uuid.NewString()
	uploadCreatedAt := time.Date(2024, time.January, 2, 3, 4, 5, 678000000, time.UTC)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.s3_multipart_uploads
  (id,in_progress_size,upload_signature,bucket_id,key,version,created_at)
values($1,10,'',$2,'object','version',$3)`, uploadID, bucket, uploadCreatedAt); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.s3_multipart_uploads_parts
  (upload_id,size,part_number,bucket_id,key,etag,version)
values($1,10,1,$2,'object','etag-1','version')`, uploadID, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `alter table storage.s3_multipart_uploads_parts drop column created_at`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.RepairBootstrap(t.Context()); err != nil {
		t.Fatalf("Bootstrap() repairing missing multipart part created_at: %v", err)
	}
	firstTimestamp := assertMultipartPartsCreatedAtShape(t, db, uploadID, uploadCreatedAt)

	var defaultTimestamp time.Time
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
insert into storage.s3_multipart_uploads_parts
  (upload_id,size,part_number,bucket_id,key,etag,version)
values($1,20,2,$2,'object','etag-2','version')
returning created_at`, uploadID, bucket).Scan(&defaultTimestamp)
	}); err != nil {
		t.Fatal(err)
	}
	if defaultTimestamp.IsZero() {
		t.Fatal("created_at default produced a zero timestamp")
	}

	if err := db.RepairBootstrap(t.Context()); err != nil {
		t.Fatalf("second Bootstrap() after multipart part repair: %v", err)
	}
	secondTimestamp := assertMultipartPartsCreatedAtShape(t, db, uploadID, uploadCreatedAt)
	if !secondTimestamp.Equal(firstTimestamp) {
		t.Fatalf("idempotent Bootstrap changed backfilled timestamp: %s -> %s", firstTimestamp, secondTimestamp)
	}
}

func assertMultipartPartsCreatedAtShape(t *testing.T, db *Pool, uploadID string, expected time.Time) time.Time {
	t.Helper()
	var actual time.Time
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if err := tx.QueryRow(t.Context(), `
select created_at from storage.s3_multipart_uploads_parts
where upload_id=$1 and part_number=1`, uploadID).Scan(&actual); err != nil {
			return err
		}
		var nullable, defaultExpression string
		if err := tx.QueryRow(t.Context(), `
select is_nullable,coalesce(column_default,'')
from information_schema.columns
where table_schema='storage' and table_name='s3_multipart_uploads_parts' and column_name='created_at'`).Scan(&nullable, &defaultExpression); err != nil {
			return err
		}
		if nullable != "NO" || !strings.Contains(defaultExpression, "now()") {
			t.Fatalf("created_at shape: nullable=%q default=%q", nullable, defaultExpression)
		}
		var valid bool
		var definition string
		if err := tx.QueryRow(t.Context(), `
select i.indisvalid,pg_get_indexdef(i.indexrelid)
from pg_index i
where i.indexrelid='storage.idx_multipart_parts_upload_number'::regclass`).Scan(&valid, &definition); err != nil {
			return err
		}
		if !valid || !strings.Contains(definition, "upload_id, part_number") {
			t.Fatalf("multipart part listing index: valid=%v definition=%q", valid, definition)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !actual.Equal(expected) {
		t.Fatalf("backfilled created_at = %s, want parent upload time %s", actual, expected)
	}
	return actual
}
