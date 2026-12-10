package database

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestParsePoolConfigOptionsAndDSNPrecedence(t *testing.T) {
	t.Setenv("PGCONNECT_TIMEOUT", "")
	t.Setenv("PGOPTIONS", "")
	maxConnections := 20
	connectionTimeout := 3 * time.Second
	statementTimeout := 30 * time.Second
	options := OpenOptions{
		MaxConnections:    &maxConnections,
		ConnectionTimeout: &connectionTimeout,
		StatementTimeout:  &statementTimeout,
	}

	config, err := parsePoolConfig("postgresql://user:pass@localhost/db?sslmode=disable", options)
	if err != nil {
		t.Fatal(err)
	}
	if config.MaxConns != 20 || config.ConnConfig.ConnectTimeout != 3*time.Second || config.ConnConfig.RuntimeParams["statement_timeout"] != "30000" {
		t.Fatalf("option config = max %d, connect %s, statement %q", config.MaxConns, config.ConnConfig.ConnectTimeout, config.ConnConfig.RuntimeParams["statement_timeout"])
	}

	for name, dsn := range map[string]string{
		"URL":     "postgresql://user:pass@localhost/db?sslmode=disable&pool_max_conns=7&connect_timeout=9&statement_timeout=1234",
		"keyword": "host=localhost user=user password=pass dbname=db pool_max_conns=7 connect_timeout=9 statement_timeout=1234",
	} {
		t.Run(name, func(t *testing.T) {
			config, err := parsePoolConfig(dsn, options)
			if err != nil {
				t.Fatal(err)
			}
			if config.MaxConns != 7 || config.ConnConfig.ConnectTimeout != 9*time.Second || config.ConnConfig.RuntimeParams["statement_timeout"] != "1234" {
				t.Fatalf("DSN precedence = max %d, connect %s, statement %q", config.MaxConns, config.ConnConfig.ConnectTimeout, config.ConnConfig.RuntimeParams["statement_timeout"])
			}
		})
	}
}

func TestLegacyMaxConnectionsStillOverridesDSN(t *testing.T) {
	maxConnections := 11
	config, err := parsePoolConfig("postgresql://user:pass@localhost/db?pool_max_conns=7", OpenOptions{
		MaxConnections:             &maxConnections,
		MaxConnectionsOverridesDSN: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if config.MaxConns != 11 {
		t.Fatalf("legacy max connections = %d, want 11", config.MaxConns)
	}
}

func TestOpenOptionsEmptyPreservesLegacyParseDefaults(t *testing.T) {
	dsn := "postgresql://user:pass@localhost/db?sslmode=disable"
	want, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	got, err := parsePoolConfig(dsn, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.MaxConns != want.MaxConns || got.ConnConfig.ConnectTimeout != want.ConnConfig.ConnectTimeout ||
		got.ConnConfig.RuntimeParams["statement_timeout"] != want.ConnConfig.RuntimeParams["statement_timeout"] {
		t.Fatalf("empty options changed defaults: got max %d/connect %s, want max %d/connect %s",
			got.MaxConns, got.ConnConfig.ConnectTimeout, want.MaxConns, want.ConnConfig.ConnectTimeout)
	}
}

func TestConnectionStringHasSettingHandlesQuotedKeywordValues(t *testing.T) {
	dsn := `host='db host' user=user options='-c statement_timeout=1' pool_max_conns = 12`
	if !connectionStringHasSetting(dsn, "pool_max_conns") {
		t.Fatal("pool_max_conns with whitespace around '=' was not detected")
	}
	if connectionStringHasSetting(dsn, "statement_timeout") {
		t.Fatal("statement_timeout nested inside an options value was treated as a top-level DSN setting")
	}
}

func TestParsePoolConfigRejectsInvalidOptions(t *testing.T) {
	dsn := "postgresql://user:pass@localhost/db"
	zero, negative := 0, -time.Second
	subMillisecond := time.Microsecond
	for name, options := range map[string]OpenOptions{
		"max connections":    {MaxConnections: &zero},
		"connection timeout": {ConnectionTimeout: &negative},
		"statement timeout":  {StatementTimeout: &subMillisecond},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parsePoolConfig(dsn, options); err == nil {
				t.Fatal("invalid OpenOptions were accepted")
			}
		})
	}
}

func TestOpenWithOptionsAppliesLivePoolLimitsIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	separator := "?"
	if strings.Contains(databaseURL, "?") {
		separator = "&"
	}
	dsn := databaseURL + separator + "pool_max_conns=3&connect_timeout=2&statement_timeout=4321"
	maxConnections := 20
	connectionTimeout := 3 * time.Second
	statementTimeout := 30 * time.Second
	db, err := OpenWithOptions(t.Context(), dsn, OpenOptions{
		MaxConnections:    &maxConnections,
		ConnectionTimeout: &connectionTimeout,
		StatementTimeout:  &statementTimeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if db.MaxConnections() != 3 || db.pool.Config().ConnConfig.ConnectTimeout != 2*time.Second {
		t.Fatalf("live DSN limits = max %d, connect %s", db.MaxConnections(), db.pool.Config().ConnConfig.ConnectTimeout)
	}
	var liveStatementTimeout string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "show statement_timeout").Scan(&liveStatementTimeout)
	}); err != nil {
		t.Fatal(err)
	}
	if liveStatementTimeout != "4321ms" {
		t.Fatalf("live statement_timeout = %q, want 4321ms", liveStatementTimeout)
	}
}
