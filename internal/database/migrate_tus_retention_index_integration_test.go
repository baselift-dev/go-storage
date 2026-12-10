package database

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestBootstrapCreatesAndRepairsTUSRetentionIndexIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	assertTUSRetentionIndex(t, db)

	// A cancelled CREATE INDEX CONCURRENTLY leaves an invalid catalog entry.
	// The migration hook must remove that known entry and rebuild it.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
update pg_index set indisvalid=false,indisready=false
where indexrelid='storage.idx_tus_uploads_expires_at_id'::regclass`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.ensureTUSRetentionIndex(t.Context()); err != nil {
		t.Fatalf("repair invalid TUS retention index: %v", err)
	}
	assertTUSRetentionIndex(t, db)
}

func assertTUSRetentionIndex(t *testing.T, db *Pool) {
	t.Helper()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var valid, ready bool
		var definition string
		if err := tx.QueryRow(t.Context(), `
select i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid)
from pg_index i
where i.indexrelid='storage.idx_tus_uploads_expires_at_id'::regclass`).Scan(&valid, &ready, &definition); err != nil {
			return err
		}
		if !valid || !ready {
			t.Fatalf("TUS retention index state: valid=%v ready=%v", valid, ready)
		}
		if !strings.Contains(definition, ` ON storage.tus_uploads USING btree (expires_at, id)`) {
			t.Fatalf("TUS retention index definition = %q", definition)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
