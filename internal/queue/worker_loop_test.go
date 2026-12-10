package queue

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestTransientWorkerDatabaseError(t *testing.T) {
	for _, code := range []string{"08000", "08001", "08003", "08006", "57P01", "57P02", "57P03", "53300", "40001", "40P01", "55P03", "57014"} {
		err := fmt.Errorf("maintenance: %w", &pgconn.PgError{Code: code})
		if class, ok := transientWorkerDatabaseError(err); !ok || class != "postgres:"+code {
			t.Errorf("SQLSTATE %s: class=%q retry=%v", code, class, ok)
		}
	}
	for _, code := range []string{"", "08007", "08P01", "28000", "28P01", "3D000", "3F000", "42501", "42P01", "42703", "23505", "53400", "XX000"} {
		err := errors.Join(context.DeadlineExceeded, &pgconn.PgError{Code: code})
		if class, ok := transientWorkerDatabaseError(err); ok || class != "" {
			t.Errorf("non-transient SQLSTATE %s was hidden by timeout: class=%q retry=%v", code, class, ok)
		}
	}
	for _, err := range []error{context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF,
		syscall.ECONNRESET, syscall.ECONNREFUSED, syscall.EPIPE, syscall.ETIMEDOUT,
		syscall.ENETUNREACH, syscall.EHOSTUNREACH,
		&net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		&net.DNSError{IsTimeout: true},
	} {
		if _, ok := transientWorkerDatabaseError(fmt.Errorf("wrapped: %w", err)); !ok {
			t.Errorf("expected retryable transport/timeout: %T %v", err, err)
		}
	}
	for _, err := range []error{nil, context.Canceled, syscall.EACCES,
		x509.UnknownAuthorityError{}, &net.DNSError{IsNotFound: true},
		errors.New("queue database is not configured"), errors.New("timeout in unknown code"),
		errors.Join(context.Canceled, &pgconn.PgError{Code: "40001"}),
	} {
		if _, ok := transientWorkerDatabaseError(err); ok {
			t.Errorf("unexpected retry for %T %v", err, err)
		}
	}
}

func TestWorkerRetryBackoffRecoveryAndFatalErrors(t *testing.T) {
	policy := defaultWorkerRetryPolicy()
	var delays []time.Duration
	policy.wait = func(_ context.Context, delay time.Duration) error {
		delays = append(delays, delay)
		return nil
	}
	calls := 0
	err := retryWorkerDatabaseOperation(t.Context(), "fixture", func(context.Context) error {
		calls++
		if calls <= 9 {
			return fmt.Errorf("connect: %w", context.DeadlineExceeded)
		}
		return nil
	}, policy)
	want := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond,
		800 * time.Millisecond, 1600 * time.Millisecond, 3200 * time.Millisecond,
		5 * time.Second, 5 * time.Second, 5 * time.Second}
	if err != nil || calls != 10 || !reflect.DeepEqual(delays, want) {
		t.Fatalf("retry calls=%d delays=%v err=%v", calls, delays, err)
	}
	for _, failure := range []error{&pgconn.PgError{Code: "42501"}, errors.New("missing configuration"), context.Canceled} {
		calls = 0
		delays = nil
		err := retryWorkerDatabaseOperation(t.Context(), "fixture", func(context.Context) error {
			calls++
			return failure
		}, policy)
		if err != failure || calls != 1 || len(delays) != 0 {
			t.Fatalf("fatal error retried: calls=%d delays=%v err=%v", calls, delays, err)
		}
	}
}

func TestWorkerJoinedPostgresErrorsAreFailClosed(t *testing.T) {
	temporary := &pgconn.PgError{Code: "57P03"}
	for _, permanentCode := range []string{"28P01", "42501", "42P01", "3D000", "08P01", "XX000"} {
		permanent := &pgconn.PgError{Code: permanentCode}
		for _, failure := range []error{
			errors.Join(temporary, permanent),
			errors.Join(permanent, temporary),
			fmt.Errorf("connect: %w", errors.Join(context.DeadlineExceeded,
				fmt.Errorf("first host: %w", temporary),
				fmt.Errorf("second host: %w", errors.Join(io.EOF, permanent)))),
		} {
			if class, retryable := transientWorkerDatabaseError(failure); retryable || class != "" {
				t.Fatalf("permanent SQLSTATE %s masked in joined error: %q %v", permanentCode, class, retryable)
			}
			calls := 0
			policy := defaultWorkerRetryPolicy()
			policy.wait = func(context.Context, time.Duration) error {
				t.Fatal("permanent aggregate entered retry backoff")
				return nil
			}
			err := retryWorkerDatabaseOperation(t.Context(), "fixture", func(context.Context) error {
				calls++
				return failure
			}, policy)
			if err != failure || calls != 1 {
				t.Fatalf("permanent aggregate changed or retried: calls=%d err=%v", calls, err)
			}
		}
	}
	for _, failure := range []error{
		errors.Join(temporary, &pgconn.PgError{Code: "40001"}),
		fmt.Errorf("connect: %w", errors.Join(io.EOF,
			errors.Join(&pgconn.PgError{Code: "08006"}, context.DeadlineExceeded), temporary)),
	} {
		if _, retryable := transientWorkerDatabaseError(failure); !retryable {
			t.Fatalf("all-transient aggregate rejected: %v", failure)
		}
	}
}

func TestWorkerRetryCancellationInterruptsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	policy := workerRetryPolicy{5 * time.Second, 5 * time.Second, func(ctx context.Context, delay time.Duration) error {
		close(entered)
		return waitWorkerRetry(ctx, delay)
	}}
	go func() {
		done <- retryWorkerDatabaseOperation(ctx, "fixture", func(context.Context) error {
			return io.EOF
		}, policy)
	}()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancellation = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt 5-second backoff")
	}
}

func TestWorkerLoopDoesNotHeartbeatDuringFailures(t *testing.T) {
	for _, step := range []string{"migration-startup", "iceberg-maintenance", "iceberg-sync", "pgboss-maintenance", "tus-cleanup", "queue-drain"} {
		t.Run(step, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			beats, calls, retries := 0, 0, 0
			operation := func(context.Context) error {
				calls++
				if calls <= 2 {
					return context.DeadlineExceeded
				}
				return nil
			}
			ops := workerLoopOperations{}
			switch step {
			case "migration-startup":
				ops.startupMigrations = operation
			case "iceberg-maintenance":
				ops.icebergMaintenance = operation
			case "iceberg-sync":
				ops.icebergSync = operation
			case "pgboss-maintenance":
				ops.maintain = operation
			case "tus-cleanup":
				ops.tusCleanup = operation
			case "queue-drain":
				ops.drain = operation
			}
			policy := defaultWorkerRetryPolicy()
			policy.wait = func(context.Context, time.Duration) error {
				retries++
				if beats != 0 {
					t.Fatal("failed operation refreshed readiness")
				}
				return nil
			}
			err := runWorkerLoop(ctx, ops, workerLoopSignals{}, func() {
				beats++
				if calls != 3 {
					t.Fatal("heartbeat before recovery")
				}
				cancel()
			}, policy)
			if !errors.Is(err, context.Canceled) || beats != 1 || calls != 3 || retries != 2 {
				t.Fatalf("beats=%d calls=%d retries=%d err=%v", beats, calls, retries, err)
			}
		})
	}
}

func TestWorkerLoopRetainsPeriodicScansAcrossOutage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	icebergTicks := make(chan time.Time, 1)
	migrationTicks := make(chan time.Time, 1)
	icebergCalls, migrationCalls, beats, retries := 0, 0, 0, 0
	ops := workerLoopOperations{
		icebergMaintenance: func(context.Context) error {
			icebergCalls++
			if icebergCalls == 2 {
				return &pgconn.PgError{Code: "57P03"}
			}
			return nil
		},
		migrationRescan: func(context.Context) error {
			migrationCalls++
			if migrationCalls == 1 {
				return &pgconn.PgError{Code: "40001"}
			}
			return nil
		},
	}
	policy := defaultWorkerRetryPolicy()
	policy.wait = func(context.Context, time.Duration) error {
		retries++
		if beats != retries {
			t.Fatalf("heartbeat progressed during periodic failure: beats=%d retries=%d", beats, retries)
		}
		return nil
	}
	err := runWorkerLoop(ctx, ops, workerLoopSignals{iceberg: icebergTicks, migration: migrationTicks}, func() {
		beats++
		switch beats {
		case 1:
			icebergTicks <- time.Now()
			migrationTicks <- time.Now()
		case 3:
			cancel()
		}
	}, policy)
	if !errors.Is(err, context.Canceled) || icebergCalls != 3 || migrationCalls != 2 || beats != 3 || retries != 2 {
		t.Fatalf("iceberg=%d migration=%d beats=%d retries=%d err=%v", icebergCalls, migrationCalls, beats, retries, err)
	}
}

func TestWorkerLoopCanceledOrFatalCycleNeverHeartbeats(t *testing.T) {
	for _, mode := range []string{"pre-canceled", "canceled in drain", "fatal maintenance", "canceled operation"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fatal := &pgconn.PgError{Code: "42P01"}
			ops := workerLoopOperations{}
			wantErr := error(context.Canceled)
			switch mode {
			case "pre-canceled":
				cancel()
			case "canceled in drain":
				ops.drain = func(context.Context) error { cancel(); return nil }
			case "fatal maintenance":
				ops.maintain = func(context.Context) error { return fatal }
				wantErr = fatal
			case "canceled operation":
				ops.tusCleanup = func(context.Context) error { return context.Canceled }
			}
			err := runWorkerLoop(ctx, ops, workerLoopSignals{}, func() { t.Fatal("invalid heartbeat") }, defaultWorkerRetryPolicy())
			if !errors.Is(err, wantErr) {
				t.Fatalf("loop error = %v, want %v", err, wantErr)
			}
		})
	}
}
