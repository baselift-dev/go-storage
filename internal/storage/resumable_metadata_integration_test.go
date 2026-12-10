package storage_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// This test installs a temporary RLS policy. Point GO_STORAGE_TEST_DATABASE_URL
// at a disposable database, never a shared development database.
func TestResumableUserMetadataParticipatesInRLSAndPersistsIntegration(t *testing.T) {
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
	bucket := "tus-metadata-" + suffix
	policy := "go_storage_tus_metadata_" + suffix
	owner := uuid.NewString()
	serviceClaims := auth.Claims{Role: "service_role", Sub: owner, Raw: map[string]any{"role": "service_role", "sub": owner}}
	claims := auth.Claims{Role: "authenticated", Sub: owner, Raw: map[string]any{"role": "authenticated", "sub": owner}}

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(db, fileStore, "tus-metadata-tenant")
	if err := service.CreateBucket(t.Context(), serviceClaims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		query := `create policy ` + pgx.Identifier{policy}.Sanitize() + ` on storage.objects
			for insert to authenticated
			with check (bucket_id like 'tus-metadata-%' and owner_id=current_setting('request.jwt.claims',true)::jsonb->>'sub'
			and user_metadata->>'owner'=current_setting('request.jwt.claims',true)::jsonb->>'sub')`
		_, err := tx.Exec(t.Context(), query)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.tus_uploads where bucket_id=$1; delete from storage.buckets where id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `drop policy if exists `+pgx.Identifier{policy}.Sanitize()+` on storage.objects`)
			return err
		})
	})

	if _, err := service.CreateResumableStreamWithUserMetadata(
		t.Context(), claims, bucket, "denied.bin", 3, "application/octet-stream", "no-cache", false,
		map[string]any{"owner": "someone-else"}, strings.NewReader("abc"),
	); err == nil {
		t.Fatal("metadata-dependent RLS accepted a mismatched owner")
	}

	wantMetadata := map[string]any{"owner": owner, "source": "tus"}
	upload, err := service.CreateResumableStreamWithUserMetadata(
		t.Context(), claims, bucket, "accepted.bin", 6, "application/octet-stream", "max-age=60", false,
		wantMetadata, strings.NewReader("abc"),
	)
	if err != nil {
		t.Fatalf("create resumable with matching metadata: %v", err)
	}
	otherReplica := storage.New(db, fileStore, "tus-metadata-tenant")
	stored, err := otherReplica.GetResumable(t.Context(), claims, upload.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.UserMetadata["owner"] != owner || stored.UserMetadata["source"] != "tus" {
		t.Fatalf("stored resumable metadata = %#v", stored.UserMetadata)
	}
	completed, err := otherReplica.AppendResumable(t.Context(), claims, upload.ID, 3, strings.NewReader("def"))
	if err != nil {
		t.Fatalf("append resumable with metadata-dependent RLS: %v", err)
	}
	if !completed.Completed {
		t.Fatalf("completed upload = %#v", completed)
	}
	object, err := service.GetObjectMetadata(t.Context(), serviceClaims, bucket, "accepted.bin", false)
	if err != nil {
		t.Fatal(err)
	}
	if object.UserMetadata["owner"] != owner || object.UserMetadata["source"] != "tus" {
		t.Fatalf("final object user_metadata = %#v", object.UserMetadata)
	}
	if object.Metadata["cacheControl"] != "max-age=60" {
		t.Fatalf("final cache control = %#v", object.Metadata["cacheControl"])
	}
}
