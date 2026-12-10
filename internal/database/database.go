package database

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/zhangjunzhao/go-storage/internal/auth"
)

var roleName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

type Pool struct{ pool *pgxpool.Pool }

// RequestScope carries the native Storage request metadata that PostgreSQL RLS
// helper functions consume through transaction-local GUCs. Keeping it on the
// context lets every storage operation preserve the HTTP route identity even
// when the service opens more than one scoped transaction.
type RequestScope struct {
	JWT       string
	Headers   map[string]any
	Method    string
	Path      string
	Operation string
}

type requestScopeContextKey struct{}

// WithRequestScope returns a context carrying an immutable copy of scope.
// Header values are expected to be JSON-compatible strings or string slices.
func WithRequestScope(ctx context.Context, scope RequestScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if scope.Headers != nil {
		headers := make(map[string]any, len(scope.Headers))
		for name, value := range scope.Headers {
			switch typed := value.(type) {
			case []string:
				headers[name] = append([]string(nil), typed...)
			default:
				headers[name] = typed
			}
		}
		scope.Headers = headers
	}
	return context.WithValue(ctx, requestScopeContextKey{}, scope)
}

// WithRequestJWT replaces only the original token in an existing request
// scope. S3 SigV4 routes call this after validating their session-token JWT.
func WithRequestJWT(ctx context.Context, token string) context.Context {
	scope, _ := ctx.Value(requestScopeContextKey{}).(RequestScope)
	scope.JWT = token
	return WithRequestScope(ctx, scope)
}

func requestScopeFromContext(ctx context.Context) RequestScope {
	if ctx == nil {
		return RequestScope{}
	}
	scope, _ := ctx.Value(requestScopeContextKey{}).(RequestScope)
	return scope
}

// OpenOptions applies production resource limits when the connection string
// does not already define the corresponding setting. Explicit DSN values take
// precedence, which permits per-pool operational overrides without changing
// process-wide environment configuration.
type OpenOptions struct {
	MaxConnections             *int
	ConnectionTimeout          *time.Duration
	StatementTimeout           *time.Duration
	MaxConnectionsOverridesDSN bool
}

func Open(ctx context.Context, databaseURL string) (*Pool, error) {
	return open(ctx, databaseURL, OpenOptions{})
}

// OpenWithMaxConnections applies the native per-tenant connection ceiling to
// a dedicated data-plane pool. A nil limit retains pgx's normal default. This
// legacy API deliberately keeps its historical explicit-argument precedence,
// even over pool_max_conns in the DSN; use OpenWithOptions for DSN precedence.
func OpenWithMaxConnections(ctx context.Context, databaseURL string, maxConnections *int) (*Pool, error) {
	return open(ctx, databaseURL, OpenOptions{MaxConnections: maxConnections, MaxConnectionsOverridesDSN: true})
}

// OpenWithOptions opens a pool with native Storage resource defaults supplied
// by the caller. A setting explicitly present in either URL or keyword/value
// DSN form wins over its option counterpart.
func OpenWithOptions(ctx context.Context, databaseURL string, options OpenOptions) (*Pool, error) {
	return open(ctx, databaseURL, options)
}

func open(ctx context.Context, databaseURL string, options OpenOptions) (*Pool, error) {
	cfg, err := parsePoolConfig(databaseURL, options)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open PostgreSQL pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping PostgreSQL: %w", err)
	}
	return &Pool{pool: pool}, nil
}

func parsePoolConfig(databaseURL string, options OpenOptions) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse PostgreSQL pool configuration: %w", err)
	}
	if options.MaxConnections != nil {
		if *options.MaxConnections < 1 {
			return nil, fmt.Errorf("PostgreSQL max connections must be positive")
		}
		if options.MaxConnectionsOverridesDSN || !connectionStringHasSetting(databaseURL, "pool_max_conns") {
			cfg.MaxConns = int32(*options.MaxConnections)
		}
	}
	if options.ConnectionTimeout != nil {
		if *options.ConnectionTimeout < 0 {
			return nil, fmt.Errorf("PostgreSQL connection timeout must be non-negative")
		}
		if !connectionStringHasSetting(databaseURL, "connect_timeout") {
			cfg.ConnConfig.ConnectTimeout = *options.ConnectionTimeout
		}
	}
	if options.StatementTimeout != nil {
		if *options.StatementTimeout < 0 {
			return nil, fmt.Errorf("PostgreSQL statement timeout must be non-negative")
		}
		if *options.StatementTimeout > 0 && options.StatementTimeout.Milliseconds() == 0 {
			return nil, fmt.Errorf("PostgreSQL statement timeout must be zero or at least one millisecond")
		}
		if !connectionStringHasSetting(databaseURL, "statement_timeout") {
			if *options.StatementTimeout == 0 {
				delete(cfg.ConnConfig.RuntimeParams, "statement_timeout")
			} else {
				cfg.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(options.StatementTimeout.Milliseconds(), 10)
			}
		}
	}
	return cfg, nil
}

func connectionStringHasSetting(connectionString, key string) bool {
	trimmed := strings.TrimSpace(connectionString)
	if parsed, err := url.Parse(trimmed); err == nil && (parsed.Scheme == "postgres" || parsed.Scheme == "postgresql") {
		return parsed.Query().Has(key)
	}
	for offset := 0; offset < len(trimmed); {
		for offset < len(trimmed) && (trimmed[offset] == ' ' || trimmed[offset] == '\t' || trimmed[offset] == '\n' || trimmed[offset] == '\r') {
			offset++
		}
		start := offset
		for offset < len(trimmed) && trimmed[offset] != '=' && trimmed[offset] != ' ' && trimmed[offset] != '\t' && trimmed[offset] != '\n' && trimmed[offset] != '\r' {
			offset++
		}
		candidate := trimmed[start:offset]
		for offset < len(trimmed) && (trimmed[offset] == ' ' || trimmed[offset] == '\t' || trimmed[offset] == '\n' || trimmed[offset] == '\r') {
			offset++
		}
		if offset >= len(trimmed) || trimmed[offset] != '=' {
			for offset < len(trimmed) && trimmed[offset] != ' ' && trimmed[offset] != '\t' && trimmed[offset] != '\n' && trimmed[offset] != '\r' {
				offset++
			}
			continue
		}
		offset++
		if candidate == key {
			return true
		}
		quoted := false
		for offset < len(trimmed) {
			character := trimmed[offset]
			if character == '\\' {
				offset += 2
				continue
			}
			if character == '\'' {
				quoted = !quoted
				offset++
				continue
			}
			if !quoted && (character == ' ' || character == '\t' || character == '\n' || character == '\r') {
				break
			}
			offset++
		}
	}
	return false
}

func (p *Pool) Close() { p.pool.Close() }

func (p *Pool) Ping(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("PostgreSQL pool is not configured")
	}
	return p.pool.Ping(ctx)
}

// MaxConnections exposes the configured pool ceiling for diagnostics and
// takeover tests; it does not query or mutate PostgreSQL server limits.
func (p *Pool) MaxConnections() int32 { return p.pool.Config().MaxConns }

// WithScope pins all queries to one transaction and configures the same LOCAL
// GUCs used by the TypeScript Storage service. LOCAL is critical: pooled
// connections must never leak a previous request's JWT or tenant to another.
func (p *Pool) WithScope(ctx context.Context, claims auth.Claims, tenantID string, fn func(pgx.Tx) error) error {
	return p.withScopeTxOptions(ctx, claims, tenantID, pgx.TxOptions{}, true, fn)
}

func (p *Pool) withScopeTxOptions(ctx context.Context, claims auth.Claims, tenantID string, options pgx.TxOptions, applyRequestRole bool, fn func(pgx.Tx) error) error {
	tx, err := p.pool.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rawClaims := claims.Raw
	if rawClaims == nil {
		rawClaims = map[string]any{}
	}
	encoded, err := json.Marshal(rawClaims)
	if err != nil {
		return fmt.Errorf("encode JWT claims: %w", err)
	}
	scope := requestScopeFromContext(ctx)
	headers := scope.Headers
	if headers == nil {
		headers = map[string]any{}
	}
	encodedHeaders, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("encode request headers: %w", err)
	}
	if _, err = tx.Exec(ctx, `select
set_config('request.jwt.claim.role',$1,true),
set_config('request.jwt',$2,true),
set_config('request.jwt.claim.sub',$3,true),
set_config('request.jwt.claims',$4,true),
set_config('request.headers',$5,true),
set_config('request.method',$6,true),
set_config('request.path',$7,true),
set_config('storage.operation',$8,true),
set_config('storage.allow_delete_query','true',true),
set_config('storage.tenant_id',$9,true)`,
		claims.Role, scope.JWT, claims.Sub, string(encoded), string(encodedHeaders),
		scope.Method, scope.Path, scope.Operation, tenantID); err != nil {
		return fmt.Errorf("set request database scope: %w", err)
	}
	if applyRequestRole && claims.Role != "" {
		if !roleName.MatchString(claims.Role) {
			return fmt.Errorf("invalid JWT role")
		}
		if _, err = tx.Exec(ctx, "set local role "+pgx.Identifier{claims.Role}.Sanitize()); err != nil {
			return fmt.Errorf("set database role: %w", err)
		}
	}
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (p *Pool) Super(ctx context.Context, fn func(pgx.Tx) error) error {
	return p.withScopeTxOptions(ctx, auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}, "default", pgx.TxOptions{}, false, fn)
}

func (p *Pool) superWithTxOptions(ctx context.Context, options pgx.TxOptions, fn func(pgx.Tx) error) error {
	return p.withScopeTxOptions(ctx, auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}, "default", options, false, fn)
}

// Notify broadcasts a control-plane change after its transaction commits.
// PostgreSQL's parameterized pg_notify avoids interpolating tenant IDs into
// SQL while retaining the same LISTEN/NOTIFY delivery model as Storage.
func (p *Pool) Notify(ctx context.Context, channel, payload string) error {
	if !roleName.MatchString(channel) {
		return fmt.Errorf("invalid notification channel")
	}
	return p.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "select pg_notify($1,$2)", channel, payload)
		return err
	})
}

// Listen holds one dedicated pooled connection for PostgreSQL notifications.
// It returns when ctx is cancelled, allowing server shutdown to release the
// listener without affecting request connections.
func (p *Pool) Listen(ctx context.Context, channel string, receive func(string)) error {
	return p.ListenReady(ctx, channel, nil, receive)
}

// ListenReady establishes LISTEN on the dedicated connection before invoking
// ready. A caller that loads current database state in ready therefore cannot
// lose a commit in the usual load-then-LISTEN window: commits before the load
// are observed by the load, while concurrent/later notifications are already
// queued on this connection.
func (p *Pool) ListenReady(ctx context.Context, channel string, ready func() error, receive func(string)) error {
	if !roleName.MatchString(channel) {
		return fmt.Errorf("invalid notification channel")
	}
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "listen "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return err
	}
	if ready != nil {
		if err := ready(); err != nil {
			return err
		}
	}
	for {
		notification, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		receive(notification.Payload)
	}
}
