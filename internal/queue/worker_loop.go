package queue

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

type workerLoopOperations struct {
	startupMigrations  func(context.Context) error
	icebergMaintenance func(context.Context) error
	icebergSync        func(context.Context) error
	maintain           func(context.Context) error
	tusCleanup         func(context.Context) error
	drain              func(context.Context) error
	migrationRescan    func(context.Context) error
}

type workerLoopSignals struct {
	poll, iceberg, migration <-chan time.Time
}

type workerRetryPolicy struct {
	initialDelay time.Duration
	maxDelay     time.Duration
	wait         func(context.Context, time.Duration) error
}

func defaultWorkerRetryPolicy() workerRetryPolicy {
	return workerRetryPolicy{100 * time.Millisecond, 5 * time.Second, waitWorkerRetry}
}

// Retry polling/scheduling operations, not arbitrary request or job handlers.
// Durable pg-boss claims, singleton scheduling, and expired-lease recovery keep
// their existing semantics; this is not an exactly-once side-effect guarantee.
// A selected maintenance tick is retried in place, so an outage cannot consume
// the tick and silently skip migration or Iceberg reconciliation.
func runWorkerLoop(ctx context.Context, operations workerLoopOperations, signals workerLoopSignals, heartbeat func(), policy workerRetryPolicy) error {
	run := func(name string, operation func(context.Context) error) error {
		return retryWorkerDatabaseOperation(ctx, name, operation, policy)
	}
	if err := run("migration-startup", operations.startupMigrations); err != nil {
		return err
	}
	if err := run("iceberg-maintenance", operations.icebergMaintenance); err != nil {
		return err
	}
	if err := run("iceberg-sync", operations.icebergSync); err != nil {
		return err
	}
	for {
		if err := run("pgboss-maintenance", operations.maintain); err != nil {
			return err
		}
		if err := run("tus-cleanup", operations.tusCleanup); err != nil {
			return err
		}
		if err := run("queue-drain", operations.drain); err != nil {
			return err
		}
		// Do not refresh readiness after cancellation or any unsuccessful step.
		if err := ctx.Err(); err != nil {
			return err
		}
		if heartbeat != nil {
			heartbeat()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-signals.poll:
		case <-signals.iceberg:
			if err := run("iceberg-maintenance", operations.icebergMaintenance); err != nil {
				return err
			}
		case <-signals.migration:
			if err := run("migration-rescan", operations.migrationRescan); err != nil {
				return err
			}
		}
	}
}

func retryWorkerDatabaseOperation(ctx context.Context, name string, operation func(context.Context) error, policy workerRetryPolicy) error {
	delay := policy.initialDelay
	retries := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if operation == nil {
			return nil
		}
		err := operation(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			if retries > 0 {
				slog.Info("queue database operation recovered", "operation", name, "retries", retries)
			}
			return nil
		}
		class, retryable := transientWorkerDatabaseError(err)
		if !retryable {
			return err
		}
		retries++
		// Raw connect errors can contain database identities/URLs. Log only a
		// bounded, allowlisted class and cadence, not the credential-bearing cause.
		slog.Warn("queue database operation temporarily unavailable", "operation", name,
			"error_class", class, "retry", retries, "retry_delay", delay)
		if err := policy.wait(ctx, delay); err != nil {
			return err
		}
		delay *= 2
		if delay > policy.maxDelay {
			delay = policy.maxDelay
		}
	}
}

func waitWorkerRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func transientWorkerDatabaseError(err error) (string, bool) {
	if errors.Is(err, context.Canceled) {
		return "", false
	}
	// Authentication/schema/configuration PgErrors win over any wrapper that
	// also looks like a connection or timeout error. No message substring or
	// blanket ConnectError classification is used.
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// A multi-address ConnectError can join failures from several hosts.
		// Inspect every branch: the first temporary failure must not mask a
		// later authentication/schema/configuration rejection (or vice versa).
		pending := []error{err}
		for len(pending) > 0 {
			current := pending[len(pending)-1]
			pending = pending[:len(pending)-1]
			var currentPG *pgconn.PgError
			if errors.As(current, &currentPG) && !transientWorkerSQLState(currentPG.Code) {
				return "", false
			}
			switch wrapped := current.(type) {
			case interface{ Unwrap() []error }:
				pending = append(pending, wrapped.Unwrap()...)
			case interface{ Unwrap() error }:
				if next := wrapped.Unwrap(); next != nil {
					pending = append(pending, next)
				}
			}
		}
		return "postgres:" + pgErr.Code, true
	}
	var networkErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) ||
		(errors.As(err, &networkErr) && networkErr.Timeout()) {
		return "timeout", true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "connection-eof", true
	}
	for _, cause := range []error{syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE,
		syscall.ETIMEDOUT, syscall.ENETUNREACH, syscall.EHOSTUNREACH} {
		if errors.Is(err, cause) {
			return "connection-transport", true
		}
	}
	return "", false
}

func transientWorkerSQLState(code string) bool {
	switch code {
	case "08000", "08001", "08003", "08006", // connection interruption
		"57P01", "57P02", "57P03", // shutdown/crash/recovery
		"53300",                   // temporary connection exhaustion
		"40001", "40P01", "55P03", // serialization/deadlock/lock conflict
		"57014": // server canceled statement (including statement timeout)
		return true
	default:
		return false
	}
}
