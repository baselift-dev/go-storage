package queue

import (
	"context"
	"fmt"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// OpenConfiguredDatabase resolves the native PG_QUEUE_CONNECTION_URL
// precedence. An unset (or byte-for-byte identical) URL reuses the metadata
// pool, preserving the transactional outbox. A distinct URL gets its own pool
// and is independently gated for pg-boss schema readiness.
func OpenConfiguredDatabase(ctx context.Context, metadata *database.Pool, cfg config.Config) (*database.Pool, func(), error) {
	queueURL := strings.TrimSpace(cfg.PGQueueConnectionURL)
	if queueURL == "" || queueURL == strings.TrimSpace(cfg.DatabaseURL) {
		if cfg.PGQueueEnabled {
			if err := metadata.RequireQueueReady(ctx); err != nil {
				return nil, func() {}, fmt.Errorf("queue database schema readiness check failed: %w", err)
			}
		}
		return metadata, func() {}, nil
	}
	// Config.Load always supplies a positive value, but this exported helper is
	// also used with programmatically constructed Config values. Preserve the
	// historical zero-value behavior there while still rejecting negatives in
	// database.OpenWithOptions.
	maxConnections := cfg.PGQueueMaxConnections
	if maxConnections == 0 {
		maxConnections = config.DefaultPGQueueMaxConnections
	}
	queueDB, err := database.OpenWithOptions(ctx, queueURL, database.OpenOptions{
		MaxConnections:    &maxConnections,
		ConnectionTimeout: &cfg.DatabaseConnectionTimeout,
		StatementTimeout:  &cfg.DatabaseStatementTimeout,
	})
	if err != nil {
		return nil, func() {}, fmt.Errorf("open configured queue database: %w", err)
	}
	closeQueue := queueDB.Close
	if cfg.DBBootstrapOnStartup {
		err = queueDB.BootstrapQueue(ctx)
	} else {
		err = queueDB.RequireQueueReady(ctx)
	}
	if err != nil {
		closeQueue()
		return nil, func() {}, fmt.Errorf("queue database schema readiness check failed: %w", err)
	}
	return queueDB, closeQueue, nil
}
