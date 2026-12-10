package storage

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns rows and one uniquely named RLS policy in the disposable
// database selected by GO_STORAGE_TEST_DATABASE_URL.
func TestListMultipartUploadsPageIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	runID := strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := "multipartlist" + runID
	policy := "multipart_list_" + runID
	owner := "owner-" + runID
	policyCreated := false
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if policyCreated {
				if _, err := tx.Exec(context.Background(), "drop policy if exists "+pgx.Identifier{policy}.Sanitize()+" on storage.s3_multipart_uploads"); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(context.Background(), `delete from storage.s3_multipart_uploads where bucket_id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	baseTime := time.Date(2026, time.September, 6, 12, 0, 0, 0, time.UTC)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,public) values($1,$1,false)`, bucket); err != nil {
			return err
		}
		rows := []struct {
			id, key, rowOwner string
			created           time.Time
		}{
			{runID + "-prefix-a", "tree/a/first", owner, baseTime},
			{runID + "-prefix-b", "tree/a/second", owner, baseTime.Add(time.Second)},
			{runID + "-upload-a", "tree/b", owner, baseTime.Add(2 * time.Second)},
			{runID + "-upload-b", "tree/b", owner, baseTime.Add(3 * time.Second)},
			{runID + "-upload-c", "tree/b", owner, baseTime.Add(4 * time.Second)},
			{runID + "-upload-d", "tree/c", owner, baseTime.Add(5 * time.Second)},
			{runID + "-literal", "literal%_/hit", owner, baseTime.Add(6 * time.Second)},
			{runID + "-wildcard", "literalXX/miss", owner, baseTime.Add(7 * time.Second)},
			{runID + "-rls-hidden", "owners/rls-hidden/first", owner, baseTime.Add(8 * time.Second)},
			{runID + "-visible", "owners/zz-visible", owner, baseTime.Add(9 * time.Second)},
		}
		for _, row := range rows {
			if _, err := tx.Exec(t.Context(), `
				insert into storage.s3_multipart_uploads
				(id,in_progress_size,upload_signature,bucket_id,key,version,owner_id,created_at)
				values($1,0,'',$2,$3,$4,$5,$6)`, row.id, bucket, row.key, uuid.NewString(), row.rowOwner, row.created); err != nil {
				return err
			}
		}
		// These rows sort before the visible owner row. If owner filtering were
		// performed after LIMIT, a one-entry page would incorrectly be empty.
		if _, err := tx.Exec(t.Context(), `
			insert into storage.s3_multipart_uploads
			(id,in_progress_size,upload_signature,bucket_id,key,version,owner_id,created_at)
			select $1 || '-foreign-' || value::text,0,'',$2,
			       'owners/' || lpad(value::text,4,'0'),gen_random_uuid()::text,'another-owner',$3::timestamptz + value * interval '1 microsecond'
			from generate_series(0,1004) value`, runID, bucket, baseTime); err != nil {
			return err
		}
		bucketLiteral := strings.ReplaceAll(bucket, "'", "''")
		statement := fmt.Sprintf(
			"create policy %s on storage.s3_multipart_uploads for select to authenticated using (bucket_id='%s' and key not like 'owners/rls-hidden/%%')",
			pgx.Identifier{policy}.Sanitize(), bucketLiteral,
		)
		if _, err := tx.Exec(t.Context(), statement); err != nil {
			return err
		}
		policyCreated = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	service := New(db, nil, "multipart-list-tenant")
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}

	t.Run("delimiter and same-key continuation", func(t *testing.T) {
		first, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", "", "", 2)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, first.Entries, []string{"prefix:tree/a/", "upload:tree/b:" + runID + "-upload-a"})
		if !first.IsTruncated || first.NextKeyMarker != "tree/b" || first.NextUploadIDMarker != runID+"-upload-a" {
			t.Fatalf("first continuation = %+v", first)
		}

		second, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", first.NextKeyMarker, first.NextUploadIDMarker, 2)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, second.Entries, []string{
			"upload:tree/b:" + runID + "-upload-b",
			"upload:tree/b:" + runID + "-upload-c",
		})
		if !second.IsTruncated || second.NextKeyMarker != "tree/b" || second.NextUploadIDMarker != runID+"-upload-c" {
			t.Fatalf("second continuation = %+v", second)
		}

		third, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", second.NextKeyMarker, second.NextUploadIDMarker, 2)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, third.Entries, []string{"upload:tree/c:" + runID + "-upload-d"})
		if third.IsTruncated || third.NextKeyMarker != "" || third.NextUploadIDMarker != "" {
			t.Fatalf("third continuation = %+v", third)
		}
	})

	t.Run("common-prefix continuation", func(t *testing.T) {
		first, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", "", "", 1)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, first.Entries, []string{"prefix:tree/a/"})
		if !first.IsTruncated || first.NextKeyMarker != "tree/a/" || first.NextUploadIDMarker == "" {
			t.Fatalf("prefix continuation = %+v", first)
		}
		next, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", first.NextKeyMarker, first.NextUploadIDMarker, 1)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, next.Entries, []string{"upload:tree/b:" + runID + "-upload-a"})
	})

	t.Run("marker rules and literal prefix", func(t *testing.T) {
		keyOnly, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "", "tree/b", "", 10)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, keyOnly.Entries, []string{"upload:tree/c:" + runID + "-upload-d"})

		ignoredUploadMarker, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "/", "", runID+"-upload-c", 1)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, ignoredUploadMarker.Entries, []string{"prefix:tree/a/"})

		literal, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "literal%_", "", "", "", 10)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, literal.Entries, []string{"upload:literal%_/hit:" + runID + "-literal"})
	})

	t.Run("RLS and owner filtering precede limit", func(t *testing.T) {
		page, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "owners/", "", "", "", 1)
		if err != nil {
			t.Fatal(err)
		}
		assertMultipartListEntries(t, page.Entries, []string{"upload:owners/zz-visible:" + runID + "-visible"})
		if page.IsTruncated {
			t.Fatalf("invisible rows affected truncation: %+v", page)
		}
	})

	t.Run("zero and invalid limits", func(t *testing.T) {
		zero, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "tree/", "", "", "", 0)
		if err != nil || len(zero.Entries) != 0 || !zero.IsTruncated || zero.NextKeyMarker != "" || zero.NextUploadIDMarker != "" {
			t.Fatalf("zero page = %+v, %v", zero, err)
		}
		for _, invalid := range []int{-1, 1001} {
			if _, err := service.ListMultipartUploadsPage(t.Context(), claims, bucket, "", "", "", "", invalid); err == nil {
				t.Fatalf("invalid limit %d accepted", invalid)
			}
		}
	})
}

func assertMultipartListEntries(t *testing.T, entries []MultipartUploadListEntry, expected []string) {
	t.Helper()
	actual := make([]string, 0, len(entries))
	for _, entry := range entries {
		kind := "upload"
		value := entry.Key + ":" + entry.UploadID
		if entry.IsPrefix {
			kind = "prefix"
			value = entry.Key
		}
		actual = append(actual, kind+":"+value)
	}
	if strings.Join(actual, "|") != strings.Join(expected, "|") {
		t.Fatalf("entries = %v, want %v", actual, expected)
	}
}
