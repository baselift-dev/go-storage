package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// Keep causes available for classification without exposing database URLs or
// identities through the InvalidTenant fallback.
type tenantDatabaseError struct {
	message string
	cause   error
}

func (e *tenantDatabaseError) Error() string { return e.message }
func (e *tenantDatabaseError) Unwrap() error { return e.cause }

// Native uses HTTP 544 for DatabaseTimeout, 429 for connection exhaustion,
// and 500 for connection SQLSTATEs. Dependency outages are not invalid tenants.
// tenantSetup permits timeout classification before body processing; ordinary
// storage errors require PostgreSQL provenance to avoid misclassifying S3 or
// client-body errors as database errors.
func (s *Server) writeDatabaseDependencyError(w http.ResponseWriter, err error, tenantSetup bool) bool {
	if errors.Is(err, context.Canceled) || hasPermanentPostgresCause(err) {
		return false
	}
	var pgErr *pgconn.PgError
	var connectErr *pgconn.ConnectError
	var networkErr net.Error
	status, code, message := 0, "", ""
	switch {
	case errors.As(err, &pgErr):
		switch {
		case pgErr.Code == "57014":
			status, code, message = 544, "DatabaseTimeout", "The connection to the database timed out"
		case pgErr.Code == "53300":
			status, code, message = http.StatusTooManyRequests, "SlowDown", "Too many connections issued to the database"
		case strings.HasPrefix(pgErr.Code, "08") || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03":
			status, code, message = http.StatusInternalServerError, "DatabaseError", "database error, code: "+pgErr.Code
		}
	case pgconn.Timeout(err):
		status, code, message = 544, "DatabaseTimeout", "The connection to the database timed out"
	case errors.As(err, &connectErr):
		if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
			status, code, message = 544, "DatabaseTimeout", "The connection to the database timed out"
		} else {
			status, code, message = http.StatusInternalServerError, "DatabaseError", "The database connection is unavailable"
		}
	case tenantSetup && !errors.Is(err, context.Canceled) &&
		(errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &networkErr) && networkErr.Timeout())):
		status, code, message = 544, "DatabaseTimeout", "The connection to the database timed out"
	}
	if status == 0 {
		return false
	}
	kind := code
	if code == "SlowDown" {
		kind = "too_many_connections"
	}
	s.writeErrorCode(w, status, strconv.Itoa(status), kind, message, code)
	return true
}

// pgconn may aggregate connection attempts. A transient first address must
// never hide a later authentication/schema failure. Unknown/cyclic oversized
// cause trees are conservatively left to the terminal error path.
func hasPermanentPostgresCause(err error) bool {
	pending := []error{err}
	for visited := 0; len(pending) > 0; visited++ {
		if visited >= 256 {
			return true
		}
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if current == nil {
			continue
		}
		if pgErr, ok := current.(*pgconn.PgError); ok {
			if pgErr.Code != "57014" && pgErr.Code != "53300" &&
				!strings.HasPrefix(pgErr.Code, "08") && pgErr.Code != "57P01" &&
				pgErr.Code != "57P02" && pgErr.Code != "57P03" {
				return true
			}
		}
		switch cause := current.(type) {
		case interface{ Unwrap() []error }:
			pending = append(pending, cause.Unwrap()...)
		case interface{ Unwrap() error }:
			pending = append(pending, cause.Unwrap())
		}
	}
	return false
}
