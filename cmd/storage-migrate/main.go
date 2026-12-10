package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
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
	inspectOnly, err := migrationEnvBool("DB_MIGRATION_INSPECT_ONLY", false)
	if err != nil {
		slog.Error("invalid migration configuration", "error", err)
		os.Exit(1)
	}
	source, err := db.InspectMigrationSource(ctx)
	if err != nil {
		slog.Error("inspect database migration source", "error", err)
		os.Exit(1)
	}
	if inspectOnly {
		encoded, marshalErr := json.MarshalIndent(source, "", "  ")
		if marshalErr != nil {
			slog.Error("encode database migration source", "error", marshalErr)
			os.Exit(1)
		}
		fmt.Println(string(encoded))
		return
	}
	acknowledgeNoRollback, err := migrationEnvBool("DB_MIGRATION_ACKNOWLEDGE_NO_BINARY_ROLLBACK", false)
	if err != nil {
		slog.Error("invalid migration configuration", "error", err)
		os.Exit(1)
	}
	policy := database.BootstrapPolicy{
		ExpectedSourceFingerprint:   strings.TrimSpace(os.Getenv("DB_MIGRATION_SOURCE_FINGERPRINT")),
		BackupReference:             strings.TrimSpace(os.Getenv("DB_MIGRATION_BACKUP_REFERENCE")),
		AcknowledgeNoBinaryRollback: acknowledgeNoRollback,
		RequireExactSource:          true,
	}

	bootstrap := func(ctx context.Context) error { return db.BootstrapWithPolicy(ctx, policy) }
	if cfg.DBBootstrapRepair {
		bootstrap = func(ctx context.Context) error { return db.RepairBootstrapWithPolicy(ctx, policy) }
	}
	if err := bootstrap(ctx); err != nil {
		slog.Error("bootstrap database", "error", err)
		os.Exit(1)
	}
	if cfg.MultiTenant {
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
	if err := db.RequireCurrentBootstrap(ctx); err != nil {
		slog.Error("verify completed database migration", "error", err)
		os.Exit(1)
	}
	if cfg.VectorBucketProvider == string(vector.BackendPGVector) && !cfg.MultiTenant && cfg.VectorStoreMigrationsEnabled {
		vectorDatabaseURL := cfg.VectorDatabaseURL
		if cfg.VectorDatabaseCreate {
			if err := vector.EnsureDedicatedDatabase(ctx, cfg.VectorDatabaseURL); err != nil {
				slog.Error("create dedicated Vector database", "error", err)
				os.Exit(1)
			}
			vectorDatabaseURL, err = vector.DeriveDatabaseURL(cfg.VectorDatabaseURL)
			if err != nil {
				slog.Error("derive dedicated Vector database URL", "error", err)
				os.Exit(1)
			}
		}
		vectorMaxConnections := 10
		vectorDB, err := database.OpenWithOptions(ctx, vectorDatabaseURL, database.OpenOptions{
			MaxConnections:    &vectorMaxConnections,
			ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
			StatementTimeout:  &cfg.DatabaseStatementTimeout,
		})
		if err != nil {
			slog.Error("open pgvector database", "error", err)
			os.Exit(1)
		}
		defer vectorDB.Close()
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
	queueURL := strings.TrimSpace(cfg.PGQueueConnectionURL)
	if queueURL != "" && queueURL != strings.TrimSpace(cfg.DatabaseURL) {
		queueDB, err := database.OpenWithOptions(ctx, queueURL, database.OpenOptions{
			MaxConnections:    &cfg.PGQueueMaxConnections,
			ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
			StatementTimeout:  &cfg.DatabaseStatementTimeout,
		})
		if err != nil {
			slog.Error("open queue database", "error", err)
			os.Exit(1)
		}
		defer queueDB.Close()
		if err := queueDB.BootstrapQueue(ctx); err != nil {
			slog.Error("bootstrap queue database", "error", err)
			os.Exit(1)
		}
		if err := queueDB.RequireQueueReady(ctx); err != nil {
			slog.Error("verify queue database", "error", err)
			os.Exit(1)
		}
	}
	slog.Info("storage database migration completed",
		"version", database.CurrentBootstrapVersion,
		"source_kind", source.Kind,
		"source_fingerprint", source.Fingerprint,
		"binary_rollback_safe", false,
	)
}

func migrationEnvBool(name string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", name, err)
	}
	return value, nil
}
