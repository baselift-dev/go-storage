package storage

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns one uniquely named bucket in GO_STORAGE_TEST_DATABASE_URL.
// Point the variable at a disposable PostgreSQL database.
func TestRESTObjectListDatabasePaginationIntegration(t *testing.T) {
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

	bucket := "rest-list-" + uuid.NewString()
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `delete from storage.objects where bucket_id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})
	seedRESTObjectListFixtures(t, db, bucket)

	service := New(db, nil, "rest-list-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}

	t.Run("v1 normalizes folder prefix and applies search and offset in PostgreSQL", func(t *testing.T) {
		items, err := service.ListObjectsV1Page(t.Context(), claims, bucket, ListObjectsV1Options{
			Prefix: "folder",
			Limit:  100,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, items, []string{"apple.txt", "application.txt", "banana.txt", "sub"})
		if items[3].ID != nil || items[3].Metadata != nil {
			t.Fatalf("logical folder = %#v, want native null ID and metadata", items[3])
		}
		for _, item := range items {
			if strings.Contains(item.Name, "folder2") {
				t.Fatalf("normalized folder prefix leaked folder2 entry: %#v", items)
			}
		}

		items, err = service.ListObjectsV1Page(t.Context(), claims, bucket, ListObjectsV1Options{
			Prefix: "folder",
			Search: "app",
			Limit:  1,
			Offset: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, items, []string{"application.txt"})
	})

	t.Run("v1 can return and offset beyond one thousand logical rows", func(t *testing.T) {
		items, err := service.ListObjectsV1Page(t.Context(), claims, bucket, ListObjectsV1Options{
			Prefix: "wide",
			Limit:  1500,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != 1105 {
			t.Fatalf("wide v1 page length = %d, want 1105", len(items))
		}
		if items[1000].Name != "item-1000" || items[1104].Name != "item-1104" {
			t.Fatalf("wide v1 tail = %q ... %q", items[1000].Name, items[1104].Name)
		}

		items, err = service.ListObjectsV1Page(t.Context(), claims, bucket, ListObjectsV1Options{
			Prefix: "wide",
			Limit:  5,
			Offset: 1100,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, items, []string{"item-1100", "item-1101", "item-1102", "item-1103", "item-1104"})
	})

	t.Run("v2 raw prefix and delimiter match native boundaries", func(t *testing.T) {
		result, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:    "folder",
			Delimiter: "/",
			Limit:     100,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, result.Folders, []string{"folder/", "folder2/"})
		if len(result.Objects) != 0 {
			t.Fatalf("raw prefix objects = %#v, want only collapsed folders", result.Objects)
		}

		result, err = service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:    "folder/",
			Delimiter: "/",
			Limit:     100,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, result.Folders, []string{"folder/sub/"})
		assertObjectListNames(t, result.Objects, []string{"folder/apple.txt", "folder/application.txt", "folder/banana.txt"})
	})

	t.Run("v2 cursor traverses more than one thousand objects without gaps", func(t *testing.T) {
		var names []string
		cursor := ""
		for page := 0; ; page++ {
			if page > 20 {
				t.Fatal("cursor did not terminate")
			}
			result, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
				Prefix: "paged/",
				Cursor: cursor,
				Limit:  97,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Folders) != 0 {
				t.Fatalf("flat page returned folders: %#v", result.Folders)
			}
			for _, object := range result.Objects {
				if slices.Contains(names, object.Name) {
					t.Fatalf("duplicate object %q", object.Name)
				}
				names = append(names, object.Name)
			}
			if !result.HasNext {
				if result.NextCursor != "" || result.NextCursorKey != "" {
					t.Fatalf("terminal cursor = %q / %q", result.NextCursor, result.NextCursorKey)
				}
				break
			}
			decoded, err := decodeObjectListCursor(result.NextCursor)
			if err != nil {
				t.Fatalf("decode generated cursor: %v", err)
			}
			if decoded.StartAfter != result.NextCursorKey {
				t.Fatalf("cursor startAfter = %q, key = %q", decoded.StartAfter, result.NextCursorKey)
			}
			cursor = result.NextCursor
		}
		if len(names) != 1105 {
			t.Fatalf("v2 object count = %d, want 1105", len(names))
		}
		for index, name := range names {
			expected := fmt.Sprintf("paged/%04d", index)
			if name != expected {
				t.Fatalf("v2 object %d = %q, want %q", index, name, expected)
			}
		}
	})

	t.Run("v2 cursor carries descending sort independently of the next request", func(t *testing.T) {
		first, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:     "paged/",
			SortColumn: "name",
			SortOrder:  "desc",
			Limit:      3,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, first.Objects, []string{"paged/1104", "paged/1103", "paged/1102"})
		second, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:    "paged/",
			Cursor:    first.NextCursor,
			SortOrder: "asc",
			Limit:     3,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, second.Objects, []string{"paged/1101", "paged/1100", "paged/1099"})
	})

	t.Run("v2 timestamp keyset breaks millisecond ties by name", func(t *testing.T) {
		var names []string
		cursor := ""
		for {
			result, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
				Prefix:     "timed/",
				Cursor:     cursor,
				SortColumn: "created_at",
				SortOrder:  "asc",
				Limit:      7,
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, object := range result.Objects {
				if slices.Contains(names, object.Name) {
					t.Fatalf("duplicate timestamp-sorted object %q", object.Name)
				}
				names = append(names, object.Name)
			}
			if !result.HasNext {
				break
			}
			cursor = result.NextCursor
		}
		if len(names) != 53 {
			t.Fatalf("timestamp object count = %d, want 53", len(names))
		}
		for index, name := range names {
			expected := fmt.Sprintf("timed/%04d", index)
			if name != expected {
				t.Fatalf("timestamp object %d = %q, want %q", index, name, expected)
			}
		}
	})

	t.Run("v2 delimiter paginates logical prefixes before limit", func(t *testing.T) {
		first, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:    "tree/",
			Delimiter: "/",
			Limit:     2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !first.HasNext {
			t.Fatal("delimiter first page was not truncated")
		}
		assertObjectListNames(t, first.Folders, []string{"tree/a/", "tree/b/"})
		if len(first.Objects) != 0 || first.NextCursorKey != "tree/b" {
			t.Fatalf("delimiter first page = %#v", first)
		}
		decoded, err := decodeObjectListCursor(first.NextCursor)
		if err != nil || decoded.StartAfter != "tree/b" {
			t.Fatalf("delimiter cursor = %#v, err=%v", decoded, err)
		}

		second, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix:    "tree/",
			Delimiter: "/",
			Cursor:    first.NextCursor,
			Limit:     2,
		})
		if err != nil {
			t.Fatal(err)
		}
		if second.HasNext || len(second.Folders) != 0 {
			t.Fatalf("delimiter second page = %#v", second)
		}
		assertObjectListNames(t, second.Objects, []string{"tree/root-1", "tree/root-2"})
	})

	t.Run("v2 prefix wildcard characters are literals", func(t *testing.T) {
		result, err := service.ListObjectsV2Page(t.Context(), claims, bucket, ListObjectsV2Options{
			Prefix: "literal_%/",
			Limit:  100,
		})
		if err != nil {
			t.Fatal(err)
		}
		assertObjectListNames(t, result.Objects, []string{"literal_%/hit"})
	})
}

func seedRESTObjectListFixtures(t *testing.T, db *database.Pool, bucket string) {
	t.Helper()
	err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,public) values($1,$1,false)`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,'noise/' || lpad(value::text,4,'0'),gen_random_uuid()::text,'{"size":1}'::jsonb
from generate_series(0,1099) value`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,name,gen_random_uuid()::text,'{"size":1}'::jsonb
from unnest($2::text[]) name`, bucket, []string{
			"folder/apple.txt", "folder/application.txt", "folder/banana.txt",
			"folder/sub/a.txt", "folder/sub/b.txt", "folder2/should-not-match.txt",
			"tree/a/one", "tree/a/two", "tree/b/one", "tree/root-1", "tree/root-2",
			"literal_%/hit", "literal_X/miss",
		}); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,'wide/item-' || lpad(value::text,4,'0'),gen_random_uuid()::text,'{"size":1}'::jsonb
from generate_series(0,1104) value`, bucket); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,'paged/' || lpad(value::text,4,'0'),gen_random_uuid()::text,'{"size":1}'::jsonb
from generate_series(0,1104) value`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata,created_at,updated_at,last_accessed_at)
select $1,'timed/' || lpad(value::text,4,'0'),gen_random_uuid()::text,'{"size":1}'::jsonb,
  timestamptz '2026-01-01 00:00:00Z' + (value / 3) * interval '1 millisecond',
  timestamptz '2026-01-01 00:00:00Z' + (value / 3) * interval '1 millisecond',
  timestamptz '2026-01-01 00:00:00Z' + (value / 3) * interval '1 millisecond'
from generate_series(0,52) value`, bucket)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func assertObjectListNames(t *testing.T, items []ObjectListItem, expected []string) {
	t.Helper()
	actual := make([]string, len(items))
	for index := range items {
		actual[index] = items[index].Name
	}
	if !slices.Equal(actual, expected) {
		t.Fatalf("object list names = %#v, want %#v", actual, expected)
	}
}
