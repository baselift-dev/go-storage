package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

func TestDatabaseDependencyErrorContract(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		tenant bool
		status int
		code   string
	}{
		{"query timeout", &pgconn.PgError{Code: "57014", Message: "secret SQL"}, false, 544, "DatabaseTimeout"},
		{"connection capacity", &pgconn.PgError{Code: "53300", Message: "secret host"}, true, 429, "SlowDown"},
		{"connection loss", &pgconn.PgError{Code: "08006", Message: "secret host"}, false, 500, "DatabaseError"},
		{"database shutdown", &pgconn.PgError{Code: "57P01"}, true, 500, "DatabaseError"},
		{"database recovery", &pgconn.PgError{Code: "57P03"}, true, 500, "DatabaseError"},
		{"tenant timeout", fmt.Errorf("secret tenant config: %w", context.DeadlineExceeded), true, 544, "DatabaseTimeout"},
		{"vector database timeout", fmt.Errorf("%w: secret binding: %w", vector.ErrBackendUnavailable, context.DeadlineExceeded), true, 544, "DatabaseTimeout"},
		{"auth remains terminal", &pgconn.PgError{Code: "28P01"}, true, 0, ""},
		{"later auth remains terminal", errors.Join(&pgconn.PgError{Code: "08006"}, &pgconn.PgError{Code: "28P01"}), true, 0, ""},
		{"earlier schema remains terminal", errors.Join(&pgconn.PgError{Code: "42P01"}, &pgconn.PgError{Code: "57014"}), false, 0, ""},
		{"RLS remains terminal", &pgconn.PgError{Code: "42501"}, false, 0, ""},
		{"schema remains terminal", &pgconn.PgError{Code: "42P01"}, true, 0, ""},
		{"unknown tenant remains terminal", errors.New("tenant not found"), true, 0, ""},
		{"cancel remains cancellation", context.Canceled, true, 0, ""},
		{"body timeout is not DB timeout", context.DeadlineExceeded, false, 0, ""},
		{"S3 denial remains terminal", minio.ErrorResponse{Code: "AccessDenied", StatusCode: 403}, false, 0, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			handled := (&Server{}).writeDatabaseDependencyError(w, tc.err, tc.tenant)
			if handled != (tc.status != 0) {
				t.Fatalf("handled=%v", handled)
			}
			if !handled {
				if w.Body.Len() != 0 {
					t.Fatal("unhandled error wrote body")
				}
				return
			}
			var body map[string]string
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || body["statusCode"] != strconv.Itoa(tc.status) || body["code"] != tc.code {
				t.Fatalf("status=%d body=%v", w.Code, body)
			}
			if strings.Contains(w.Body.String(), "secret") {
				t.Fatal("internal detail leaked")
			}
		})
	}
}

func TestDatabaseDependencyErrorRealConnectionFailure(t *testing.T) {
	// An owned loopback listener closes immediately, exercising pgx's real
	// ConnectError without assuming an unused port or contacting a database.
	listener, listenErr := net.Listen("tcp", "127.0.0.1:0")
	if listenErr != nil {
		t.Fatal(listenErr)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			_ = conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	db, err := database.Open(ctx, "postgres://probe:secret@"+listener.Addr().String()+"/probe?sslmode=disable&connect_timeout=1")
	if db != nil {
		db.Close()
		t.Fatal("unexpected PostgreSQL connection")
	}
	if err == nil {
		t.Fatal("expected connect failure")
	}
	w := httptest.NewRecorder()
	if !(&Server{}).writeDatabaseDependencyError(w, err, true) || w.Code != 500 {
		t.Fatalf("status=%d error=%T %v", w.Code, err, err)
	}
	if strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), "127.0.0.1") {
		t.Fatal("connection details leaked")
	}
}

func TestTenantDatabaseErrorPreservesSanitizedCause(t *testing.T) {
	err := &tenantDatabaseError{"tenant database unavailable", context.DeadlineExceeded}
	if err.Error() != "tenant database unavailable" || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestDatabaseDependencyReadTimeoutIntegration(t *testing.T) {
	url := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err = db.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "select pg_sleep(1)")
		return err
	})
	var connectErr *pgconn.ConnectError
	if !pgconn.Timeout(err) || errors.As(err, &connectErr) {
		t.Fatalf("expected typed query timeout, got %T %v", err, err)
	}
	w := httptest.NewRecorder()
	if !(&Server{}).writeDatabaseDependencyError(w, err, false) || w.Code != 544 {
		t.Fatalf("status=%d error=%v", w.Code, err)
	}
}
