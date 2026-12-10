package storage

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns one bucket and upload in GO_STORAGE_TEST_DATABASE_URL. Point
// the variable at a disposable PostgreSQL database.
func TestListMultipartPartsPageIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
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
	bucket := "listparts" + runID
	uploadID := "upload-" + runID
	key := "folder/object.bin"
	owner := "owner-" + runID
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `delete from storage.s3_multipart_uploads where id=$1`, uploadID); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	baseTime := time.Date(2026, time.September, 6, 7, 8, 9, 123000000, time.UTC)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,public) values($1,$1,false)`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.s3_multipart_uploads
  (id,in_progress_size,upload_signature,bucket_id,key,version,owner_id,created_at)
values($1,60,'',$2,$3,$4,$5,$6)`, uploadID, bucket, key, uuid.NewString(), owner, baseTime.Add(-time.Minute)); err != nil {
			return err
		}
		for _, number := range []int{3, 1, 2} {
			if _, err := tx.Exec(t.Context(), `
insert into storage.s3_multipart_uploads_parts
  (upload_id,size,part_number,bucket_id,key,etag,owner_id,version,created_at)
values($1,$2,$3,$4,$5,$6,$7,$8,$9)`, uploadID, int64(number*10), number, bucket, key, "etag-"+strconv.Itoa(number), owner, uuid.NewString(), baseTime.Add(time.Duration(number)*time.Second)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	service := New(db, nil, "list-parts-tenant")
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}

	marker := 0
	seen := map[int]bool{}
	for expected := 1; expected <= 3; expected++ {
		page, err := service.ListMultipartPartsPageForObject(t.Context(), claims, uploadID, bucket, key, marker, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Parts) != 1 || page.Parts[0].Number != expected {
			t.Fatalf("page after marker %d = %+v, want part %d", marker, page, expected)
		}
		part := page.Parts[0]
		if seen[part.Number] {
			t.Fatalf("part %d was returned twice", part.Number)
		}
		seen[part.Number] = true
		if part.ETag != "etag-"+strconv.Itoa(expected) || part.Size != int64(expected*10) || !part.CreatedAt.Equal(baseTime.Add(time.Duration(expected)*time.Second)) {
			t.Fatalf("part %d projection = %+v", expected, part)
		}
		if expected < 3 {
			if !page.IsTruncated || page.NextPartNumberMarker != expected {
				t.Fatalf("part %d continuation = %+v", expected, page)
			}
			marker = page.NextPartNumberMarker
		} else if page.IsTruncated || page.NextPartNumberMarker != 0 {
			t.Fatalf("terminal page = %+v", page)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("visited parts = %v", seen)
	}

	defaultPage, err := service.ListMultipartPartsPageForObject(t.Context(), claims, uploadID, bucket, key, 0, 0)
	if err != nil || defaultPage.IsTruncated || len(defaultPage.Parts) != 3 {
		t.Fatalf("default 1000-part page = %+v, err=%v", defaultPage, err)
	}
	emptyPage, err := service.ListMultipartPartsPageForObject(t.Context(), claims, uploadID, bucket, key, 3, 1000)
	if err != nil || emptyPage.IsTruncated || len(emptyPage.Parts) != 0 {
		t.Fatalf("page after final part = %+v, err=%v", emptyPage, err)
	}

	if _, err := service.ListMultipartPartsPageForObject(t.Context(), claims, uploadID, bucket, "other-key", 0, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mismatched object error = %v, want ErrNotFound", err)
	}
	for _, input := range []struct{ marker, limit int }{{-1, 1}, {10001, 1}, {0, -1}, {0, 1001}} {
		if _, err := service.ListMultipartPartsPageForObject(t.Context(), claims, uploadID, bucket, key, input.marker, input.limit); !errors.Is(err, ErrInvalidMultipartPartsPage) {
			t.Fatalf("marker=%d limit=%d error = %v, want ErrInvalidMultipartPartsPage", input.marker, input.limit, err)
		}
	}
}
