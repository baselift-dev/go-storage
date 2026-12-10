package storage

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestAccessDeniedMapsPrivilegeErrors(t *testing.T) {
	rls := &pgconn.PgError{Code: "42501", Message: `new row violates row-level security policy for table "objects"`}
	if msg, ok := AccessDenied(fmt.Errorf("insert object: %w", rls)); !ok || msg != "new row violates row-level security policy" {
		t.Fatalf("rls: %q %v", msg, ok)
	}
	grant := &pgconn.PgError{Code: "42501", Message: "permission denied for schema storage"}
	if msg, ok := AccessDenied(grant); !ok || msg != "permission denied for schema storage" {
		t.Fatalf("grant: %q %v", msg, ok)
	}
	if _, ok := AccessDenied(&pgconn.PgError{Code: "23505", Message: "duplicate key"}); ok {
		t.Fatal("a unique violation is not an access denial")
	}
	if _, ok := AccessDenied(errors.New("plain")); ok {
		t.Fatal("a plain error is not an access denial")
	}
	normalized := normalizeError(fmt.Errorf("wrapped: %w", rls))
	var denied *AccessDeniedError
	if !errors.As(normalized, &denied) || denied.Message != "new row violates row-level security policy" {
		t.Fatalf("normalizeError should classify 42501: %v", normalized)
	}
	if msg, ok := AccessDenied(normalized); !ok || msg != denied.Message {
		t.Fatalf("AccessDenied should recognise the normalized error: %q %v", msg, ok)
	}
}
