package storage_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// This test creates a temporary RLS policy and rows in the configured
// database. GO_STORAGE_TEST_DATABASE_URL must name a disposable database.
func TestAuthorizeObjectReadsUsesOneCallerScopedRLSQueryIntegration(t *testing.T) {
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

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := "batch-read-" + suffix
	policy := "go_storage_batch_read_" + suffix
	owner := uuid.NewString()
	otherOwner := uuid.NewString()
	versions := map[string]string{
		"visible-a.txt": uuid.NewString(),
		"visible-b.txt": uuid.NewString(),
		"hidden.txt":    uuid.NewString(),
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1`, bucket); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `delete from storage.buckets where id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "drop policy if exists "+pgx.Identifier{policy}.Sanitize()+" on storage.objects")
			return err
		})
	})

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), fmt.Sprintf(`
			create policy %s on storage.objects
			for select to authenticated
			using (bucket_id=%s and owner_id=current_setting('request.jwt.claims',true)::jsonb->>'sub')`,
			pgx.Identifier{policy}.Sanitize(), quoteSQLLiteral(bucket))); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
			insert into storage.objects(bucket_id,name,owner,owner_id,version,metadata,user_metadata)
			values ($1,'visible-a.txt',$2::uuid,$2::text,$3,'{"marker":"a"}'::jsonb,'{"custom":"a"}'::jsonb),
			       ($1,'visible-b.txt',$2::uuid,$2::text,$4,'{"marker":"b"}'::jsonb,'{}'::jsonb),
			       ($1,'hidden.txt',$5::uuid,$5::text,$6,'{"marker":"hidden"}'::jsonb,'{}'::jsonb)`,
			bucket, owner, versions["visible-a.txt"], versions["visible-b.txt"], otherOwner, versions["hidden.txt"])
		return err
	}); err != nil {
		t.Fatal(err)
	}

	service := storage.New(db, nil, "batch-read-tenant-"+suffix)
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}
	objects, err := service.AuthorizeObjectReads(t.Context(), claims, bucket, []string{
		"visible-b.txt", "missing.txt", "hidden.txt", "visible-a.txt", "visible-b.txt",
	})
	if err != nil {
		t.Fatalf("AuthorizeObjectReads: %v", err)
	}
	byName := make(map[string]storage.Object, len(objects))
	for _, object := range objects {
		if _, exists := byName[object.Name]; exists {
			t.Fatalf("duplicate database row returned for %q: %#v", object.Name, objects)
		}
		byName[object.Name] = object
	}
	if len(byName) != 2 {
		t.Fatalf("visible objects = %#v, want visible-a.txt and visible-b.txt only", objects)
	}
	for _, name := range []string{"visible-a.txt", "visible-b.txt"} {
		object, ok := byName[name]
		if !ok || object.BucketID != bucket || object.Version != versions[name] {
			t.Fatalf("object %q = %#v, present=%v", name, object, ok)
		}
	}
	if byName["visible-a.txt"].Metadata["marker"] != "a" || byName["visible-a.txt"].UserMetadata["custom"] != "a" {
		t.Fatalf("visible-a metadata was not scanned: %#v", byName["visible-a.txt"])
	}
	if _, ok := byName["hidden.txt"]; ok {
		t.Fatalf("RLS-hidden object was returned: %#v", objects)
	}
}

func quoteSQLLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
