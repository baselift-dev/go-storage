package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
)

type workerHealth struct {
	staleAfter         time.Duration
	lastSuccessfulPoll atomic.Pointer[time.Time]
}

func (h *workerHealth) markSuccessfulPoll() {
	h.markSuccessfulPollAt(time.Now())
}

func (h *workerHealth) markSuccessfulPollAt(at time.Time) {
	h.lastSuccessfulPoll.Store(&at)
}

func (h *workerHealth) readyAt(now time.Time) bool {
	last := h.lastSuccessfulPoll.Load()
	if last == nil {
		return false
	}
	age := now.Sub(*last)
	return age >= 0 && age <= h.staleAfter
}

func (h *workerHealth) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	if !h.readyAt(time.Now()) {
		http.Error(w, "worker poll is not healthy", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	if !cfg.PGQueueEnabled {
		slog.Error("worker requires PG_QUEUE_ENABLE=true")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	db, err := database.OpenWithOptions(ctx, cfg.DatabaseURL, database.OpenOptions{
		MaxConnections:    &cfg.DatabaseMaxConnections,
		ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
		StatementTimeout:  &cfg.DatabaseStatementTimeout,
	})
	if err != nil {
		slog.Error("open database", "error", err)
		os.Exit(1)
	}
	defer db.Close()
	if cfg.DBBootstrapOnStartup {
		if err := db.BootstrapWithPolicy(ctx, database.BootstrapPolicy{
			ExpectedSourceFingerprint:   cfg.DBMigrationSourceFingerprint,
			BackupReference:             cfg.DBMigrationBackupReference,
			AcknowledgeNoBinaryRollback: cfg.DBMigrationAcknowledgeNoRollback,
			RequireExactSource:          true,
		}); err != nil {
			slog.Error("bootstrap database", "error", err)
			os.Exit(1)
		}
	} else if err := db.RequireCurrentBootstrap(ctx); err != nil {
		slog.Error("database schema readiness check failed", "error", err)
		os.Exit(1)
	}
	if cfg.DBBootstrapOnStartup && cfg.MultiTenant {
		if err := db.MigrateLegacyControlPlane(ctx, database.LegacyControlPlaneDefaults{
			EncryptionKey: cfg.EncryptionKey,
			AnonKey:       cfg.AnonKey,
			DatabaseURL:   cfg.DatabaseURL,
			JWTSecret:     cfg.JWTSecret,
			ServiceKey:    cfg.ServiceKey,
		}); err != nil {
			slog.Error("migrate legacy control plane", "error", err)
			os.Exit(1)
		}
	}
	queueDB := db
	closeQueueDB := func() {}
	queueURL := strings.TrimSpace(cfg.PGQueueConnectionURL)
	if queueURL != "" && queueURL != strings.TrimSpace(cfg.DatabaseURL) {
		queueDB, err = database.OpenWithOptions(ctx, queueURL, database.OpenOptions{
			MaxConnections:    &cfg.PGQueueMaxConnections,
			ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
			StatementTimeout:  &cfg.DatabaseStatementTimeout,
		})
		if err == nil {
			if cfg.DBBootstrapOnStartup {
				err = queueDB.BootstrapQueue(ctx)
			} else {
				err = queueDB.RequireQueueReady(ctx)
			}
		}
		if err != nil {
			if queueDB != nil {
				queueDB.Close()
			}
			slog.Error("open queue database", "error", err)
			os.Exit(1)
		}
		closeQueueDB = queueDB.Close
	} else if err := db.RequireQueueReady(ctx); err != nil {
		slog.Error("queue database schema readiness check failed", "error", err)
		os.Exit(1)
	}
	defer closeQueueDB()

	health := &workerHealth{staleAfter: cfg.WorkerHealthStaleAfter}
	healthMux := http.NewServeMux()
	healthMux.Handle("/health", health)
	healthAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.WorkerHealthPort))
	healthListener, err := net.Listen("tcp", healthAddress)
	if err != nil {
		slog.Error("listen for worker health", "error", err)
		os.Exit(1)
	}
	healthServer := &http.Server{Handler: healthMux, ReadHeaderTimeout: 2 * time.Second}
	healthErrors := make(chan error, 1)
	go func() { healthErrors <- healthServer.Serve(healthListener) }()

	workerErrors := make(chan error, 1)
	workerQueue := queue.NewWithQueueDatabase(db, queueDB, cfg)
	go func() {
		workerErrors <- workerQueue.RunWorkerWithHeartbeat(ctx, health.markSuccessfulPoll)
	}()
	slog.Info("storage queue worker started", "poll_interval", cfg.PGQueuePollInterval, "health_address", healthAddress)

	var runErr error
	select {
	case <-ctx.Done():
	case runErr = <-workerErrors:
		if runErr == nil && ctx.Err() == nil {
			runErr = fmt.Errorf("queue worker stopped without cancellation")
		}
	case runErr = <-healthErrors:
		if errors.Is(runErr, http.ErrServerClosed) {
			runErr = nil
		}
	}
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	_ = healthServer.Shutdown(shutdownCtx)
	cancelShutdown()
	if runErr != nil && ctx.Err() == nil {
		slog.Error("storage queue worker stopped", "error", runErr)
		os.Exit(1)
	}
}
