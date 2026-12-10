package vector

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// GO_STORAGE_TEST_DATABASE_URL must name a disposable database whose login can
// create a temporary role. The test restores ownership/ACLs before returning.
func TestPGVectorReadyRejectsForeignOwnersAndACLsIntegration(t *testing.T) {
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

	service := NewWithOptions(db, Options{
		Backend:          BackendPGVector,
		TenantID:         "vector-security-test",
		MaxBuckets:       10,
		MaxIndexes:       10,
		LimitsConfigured: true,
		StoreMigrations:  true,
	})
	if err := service.Ready(t.Context()); err != nil {
		t.Fatalf("establish secure pgvector baseline: %v", err)
	}

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	foreignRole := "vector_foreign_" + suffix
	foreignTable := "foreign_owner_" + suffix
	grantedTable := "foreign_acl_" + suffix
	roleIdentifier := pgx.Identifier{foreignRole}.Sanitize()
	foreignTableIdentifier := pgx.Identifier{"storage_vectors", foreignTable}.Sanitize()
	grantedTableIdentifier := pgx.Identifier{"storage_vectors", grantedTable}.Sanitize()
	identityIdentifier := pgx.Identifier{"storage_vectors", "go_storage_database_identity"}.Sanitize()
	bindingIdentifier := pgx.Identifier{"storage", "vector_physical_database_bindings"}.Sanitize()
	var databaseOwner string
	var physicalDatabaseID string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if err := tx.QueryRow(t.Context(), `select pg_get_userbyid(datdba) from pg_database where datname=current_database()`).Scan(&databaseOwner); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select id::text from storage_vectors.go_storage_database_identity where singleton`).Scan(&physicalDatabaseID); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "create role "+roleIdentifier+" nologin")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	databaseOwnerIdentifier := pgx.Identifier{databaseOwner}.Sanitize()
	cleanup := func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(context.Background(), "alter schema storage_vectors owner to "+databaseOwnerIdentifier)
			_, _ = tx.Exec(context.Background(), "revoke create on schema storage_vectors from "+roleIdentifier)
			_, _ = tx.Exec(context.Background(), "alter table "+identityIdentifier+" owner to "+databaseOwnerIdentifier)
			_, _ = tx.Exec(context.Background(), "revoke all on "+identityIdentifier+" from "+roleIdentifier)
			_, _ = tx.Exec(context.Background(), "alter table "+identityIdentifier+" drop column if exists unexpected")
			_, _ = tx.Exec(context.Background(), `insert into storage_vectors.go_storage_database_identity(singleton,id)
values(true,$1) on conflict(singleton) do nothing`, physicalDatabaseID)
			_, _ = tx.Exec(context.Background(), "alter table "+bindingIdentifier+" owner to "+databaseOwnerIdentifier)
			_, _ = tx.Exec(context.Background(), "revoke all on "+bindingIdentifier+" from "+roleIdentifier)
			_, _ = tx.Exec(context.Background(), "alter table "+bindingIdentifier+" enable row level security")
			_, _ = tx.Exec(context.Background(), "alter table "+bindingIdentifier+" drop column if exists unexpected")
			_, _ = tx.Exec(context.Background(), "drop table if exists "+foreignTableIdentifier)
			_, _ = tx.Exec(context.Background(), "drop table if exists "+grantedTableIdentifier)
			_, _ = tx.Exec(context.Background(), "drop role if exists "+roleIdentifier)
			return nil
		})
	}
	t.Cleanup(cleanup)

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter schema storage_vectors owner to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "database owner") {
		t.Fatalf("foreign schema owner readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter schema storage_vectors owner to "+databaseOwnerIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "grant create on schema storage_vectors to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "grants CREATE") {
		t.Fatalf("foreign schema CREATE readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "revoke create on schema storage_vectors from "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+identityIdentifier+" owner to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity must be owned") {
		t.Fatalf("foreign pgvector identity owner readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+identityIdentifier+" owner to "+databaseOwnerIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "grant select on "+identityIdentifier+" to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity grants privileges") {
		t.Fatalf("foreign pgvector identity ACL readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "revoke all on "+identityIdentifier+" from "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+identityIdentifier+" add column unexpected integer")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "incompatible shape") {
		t.Fatalf("pgvector identity column drift readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+identityIdentifier+" drop column unexpected")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from storage_vectors.go_storage_database_identity where singleton`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "exactly one singleton") {
		t.Fatalf("missing pgvector identity singleton readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `insert into storage_vectors.go_storage_database_identity(singleton,id) values(true,$1)`, physicalDatabaseID)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" owner to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "binding must be owned") {
		t.Fatalf("foreign pgvector binding owner readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" owner to "+databaseOwnerIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "grant select on "+bindingIdentifier+" to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "binding grants privileges") {
		t.Fatalf("foreign pgvector binding ACL readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "revoke all on "+bindingIdentifier+" from "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" disable row level security")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "row level security") {
		t.Fatalf("disabled pgvector binding RLS readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" enable row level security")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" add column unexpected integer")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "binding relation has an incompatible shape") {
		t.Fatalf("pgvector binding shape readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "alter table "+bindingIdentifier+" drop column unexpected")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "create table "+foreignTableIdentifier+"(id integer)"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "alter table "+foreignTableIdentifier+" owner to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "physical table") {
		t.Fatalf("foreign physical table owner readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "drop table "+foreignTableIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "create table "+grantedTableIdentifier+"(id integer)"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "grant select on "+grantedTableIdentifier+" to "+roleIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "grant privileges") {
		t.Fatalf("foreign physical table ACL readiness error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "drop table "+grantedTableIdentifier)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.Ready(t.Context()); err != nil {
		t.Fatalf("restored pgvector readiness: %v", err)
	}
}
