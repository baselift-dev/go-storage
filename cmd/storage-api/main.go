package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
	"github.com/zhangjunzhao/go-storage/internal/server"
	"github.com/zhangjunzhao/go-storage/internal/storage"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("invalid configuration", "error", err)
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
	} else if cfg.PGQueueEnabled {
		if err := db.RequireQueueReady(ctx); err != nil {
			slog.Error("queue database schema readiness check failed", "error", err)
			os.Exit(1)
		}
	}
	defer closeQueueDB()
	vectorDB := db
	closeVectorDB := func() {}
	if cfg.VectorBucketProvider == string(vector.BackendPGVector) && !cfg.MultiTenant && (cfg.VectorEnabled || cfg.VectorStoreMigrationsEnabled) {
		vectorDatabaseURL := cfg.VectorDatabaseURL
		if cfg.VectorDatabaseCreate {
			if cfg.VectorStoreMigrationsEnabled {
				if err := vector.EnsureDedicatedDatabase(ctx, cfg.VectorDatabaseURL); err != nil {
					slog.Error("create dedicated Vector database", "error", err)
					os.Exit(1)
				}
			}
			vectorDatabaseURL, err = vector.DeriveDatabaseURL(cfg.VectorDatabaseURL)
			if err != nil {
				slog.Error("derive dedicated Vector database URL", "error", err)
				os.Exit(1)
			}
		}
		vectorMaxConnections := 10
		vectorDB, err = database.OpenWithOptions(ctx, vectorDatabaseURL, database.OpenOptions{
			MaxConnections:    &vectorMaxConnections,
			ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
			StatementTimeout:  &cfg.DatabaseStatementTimeout,
		})
		if err != nil {
			slog.Error("open pgvector database", "error", err)
			os.Exit(1)
		}
		closeVectorDB = vectorDB.Close
	}
	defer closeVectorDB()
	if cfg.VectorBucketProvider == string(vector.BackendPGVector) && !cfg.MultiTenant && !cfg.VectorEnabled && cfg.VectorStoreMigrationsEnabled {
		migrator := vector.NewWithOptions(db, vector.Options{
			Backend:         vector.BackendPGVector,
			TenantID:        cfg.TenantID,
			StoreMigrations: true,
			VectorDB:        vectorDB,
		})
		if err := migrator.Ready(ctx); err != nil {
			slog.Error("migrate pgvector database", "error", err)
			os.Exit(1)
		}
	}
	blobs, err := blob.New(cfg)
	if err != nil {
		slog.Error("open object backend", "error", err)
		os.Exit(1)
	}
	storageService := storage.New(db, blobs, cfg.TenantID, cfg.TUSUseFileVersionSeparator)
	storageService.SetEmptyBucketMax(cfg.StorageEmptyBucketMax)
	storageService.SetReservedBucketSuffix(cfg.IcebergBucketDetectionSuffix)
	storageService.SetTUSExpiry(cfg.TUSURLExpiry)
	storageService.SetTUSMaxConcurrentUploads(cfg.TUSMaxConcurrentUploads)
	// In single-tenant mode the native global upload ceiling is the tenant
	// ceiling. Multitenant request services replace it with public.tenants.
	if !cfg.MultiTenant {
		limit := cfg.UploadFileSizeLimit
		storageService.SetTenantLimits(&limit, nil)
	}
	// The queue sink also carries physical object/TUS cleanup outboxes, which
	// are required even when lifecycle webhooks are disabled.
	storageQueue := queue.NewWithQueueDatabase(db, queueDB, cfg)
	storageService.SetLifecycleEventSink(storageQueue)
	api := server.NewWithQueueAndVectorDatabase(cfg, queueDB, vectorDB, storageService)
	if err := api.Ready(); err != nil {
		slog.Error("storage API is not ready", "error", err)
		os.Exit(1)
	}
	errCh := make(chan error, 4)
	if cfg.MultiTenant {
		go func() {
			if err := api.ListenForTenantUpdates(ctx); err != nil && ctx.Err() == nil {
				slog.Error("tenant update listener stopped", "error", err)
			}
		}()
	}
	if cfg.PrometheusMetricsEnabled {
		go func() {
			if err := api.ListenForMetricUpdates(ctx); err != nil && ctx.Err() == nil {
				errCh <- err
			}
		}()
	}
	apiServer := &http.Server{
		Addr:              cfg.Address(),
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       65 * time.Second,
	}

	if cfg.PGQueueEnabled && cfg.PGQueueWorkersEnabled {
		go func() {
			slog.Info("storage embedded queue worker started", "poll_interval", cfg.PGQueuePollInterval)
			if err := storageQueue.RunWorker(ctx); err != nil {
				errCh <- err
			}
		}()
	}
	go func() {
		slog.Info("storage API listening", "address", cfg.Address(), "version", cfg.Version)
		errCh <- apiServer.ListenAndServe()
	}()

	var adminServer *http.Server
	if cfg.MultiTenant {
		adminAPI := server.NewAdminWithQueueDatabase(cfg, queueDB, storageService)
		adminAPI.UseHTTPMetricsFrom(api)
		adminServer = &http.Server{
			Addr:              cfg.AdminAddress(),
			Handler:           adminAPI.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout:       65 * time.Second,
		}
		go func() {
			slog.Info("storage admin API listening", "address", cfg.AdminAddress())
			errCh <- adminServer.ListenAndServe()
		}()
	}

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			slog.Error("storage server stopped unexpectedly", "error", err)
			os.Exit(1)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := apiServer.Shutdown(shutdownCtx); err != nil {
		slog.Error("storage API shutdown failed", "error", err)
	}
	if adminServer != nil {
		if err := adminServer.Shutdown(shutdownCtx); err != nil {
			slog.Error("storage admin API shutdown failed", "error", err)
		}
	}
}
