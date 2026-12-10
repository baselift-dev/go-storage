package database

import (
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestBootstrapCreatesAndRepairsS3ListingIndexIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertS3ListingIndex(t, db)

	// Multiple API/worker replicas may bootstrap the same tenant database at
	// once. The dedicated advisory lock must make the idempotent fast path safe.
	var wg sync.WaitGroup
	errorsByWorker := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errorsByWorker <- db.ensureObjectsBucketNameIndex(t.Context())
		}()
	}
	wg.Wait()
	close(errorsByWorker)
	for err := range errorsByWorker {
		if err != nil {
			t.Fatalf("concurrent index ensure: %v", err)
		}
	}

	// Model the catalog state left by an interrupted CREATE INDEX
	// CONCURRENTLY. IF NOT EXISTS alone would silently retain this unusable
	// entry; the hook must drop it concurrently and rebuild it.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update pg_index set indisvalid=false,indisready=false
where indexrelid='storage.idx_objects_bucket_id_name'::regclass`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.ensureObjectsBucketNameIndex(t.Context()); err != nil {
		t.Fatalf("repair invalid concurrent index: %v", err)
	}
	assertS3ListingIndex(t, db)
}

func assertS3ListingIndex(t *testing.T, db *Pool) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var valid, ready bool
		var definition string
		if err := tx.QueryRow(t.Context(), `
select i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid)
from pg_index i
where i.indexrelid='storage.idx_objects_bucket_id_name'::regclass`).Scan(&valid, &ready, &definition); err != nil {
			return err
		}
		if !valid || !ready {
			t.Fatalf("S3 listing index state: valid=%v ready=%v", valid, ready)
		}
		if definition == "" {
			t.Fatal("S3 listing index definition is empty")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
