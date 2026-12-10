package vector

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const DedicatedDatabaseName = "storage_vectors"

// DeriveDatabaseURL mirrors native Storage's VECTOR_DATABASE_CREATE=true
// topology: the configured URL is a maintenance database on the target server
// and the runtime pool changes only its database path to storage_vectors.
func DeriveDatabaseURL(maintenanceURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(maintenanceURL))
	if err != nil || (parsed.Scheme != "postgres" && parsed.Scheme != "postgresql") || parsed.Host == "" || parsed.Opaque != "" {
		return "", fmt.Errorf("VECTOR_DATABASE_URL must be an absolute postgres or postgresql URL")
	}
	if parsed.Fragment != "" {
		return "", fmt.Errorf("VECTOR_DATABASE_URL must not contain a fragment")
	}
	parsed.Path = "/" + DedicatedDatabaseName
	parsed.RawPath = ""
	return parsed.String(), nil
}

// EnsureDedicatedDatabase creates the fixed, code-owned database name from a
// maintenance connection. CREATE DATABASE cannot run in a transaction. A
// duplicate caused by a concurrent process is accepted after PostgreSQL has
// made the database visible.
func EnsureDedicatedDatabase(ctx context.Context, maintenanceURL string) error {
	connection, err := pgx.Connect(ctx, strings.TrimSpace(maintenanceURL))
	if err != nil {
		return fmt.Errorf("connect to VECTOR_DATABASE_URL maintenance database: %w", err)
	}
	defer connection.Close(context.Background())
	var exists bool
	if err := connection.QueryRow(ctx, `select exists(select 1 from pg_database where datname=$1)`, DedicatedDatabaseName).Scan(&exists); err != nil {
		return fmt.Errorf("inspect dedicated Vector database: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := connection.Exec(ctx, `create database storage_vectors`); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P04" {
			return nil
		}
		return fmt.Errorf("create dedicated Vector database: %w", err)
	}
	return nil
}
