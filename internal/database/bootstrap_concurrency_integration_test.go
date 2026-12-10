package database

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestBootstrapLifecycleLockDoesNotHoldTransactionIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	lockConn, err := db.acquireBootstrapLifecycleLock(t.Context())
	if err != nil {
		t.Fatalf("acquireBootstrapLifecycleLock() = %v", err)
	}
	defer releaseBootstrapLifecycleLock(lockConn)

	var state string
	var transactionIDIsNull, transactionStartIsNull bool
	if err := db.pool.QueryRow(t.Context(), `
select state,backend_xid is null,xact_start is null
from pg_stat_activity where pid=$1`, lockConn.PgConn().PID()).Scan(&state, &transactionIDIsNull, &transactionStartIsNull); err != nil {
		t.Fatalf("inspect Bootstrap lifecycle lock connection: %v", err)
	}
	if state != "idle" || !transactionIDIsNull || !transactionStartIsNull {
		t.Fatalf("Bootstrap lifecycle lock connection state=%q backend_xid_null=%t xact_start_null=%t, want idle without transaction", state, transactionIDIsNull, transactionStartIsNull)
	}
}

func TestBootstrapLifecycleWaiterDoesNotBlockConcurrentIndexIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `create table public.bootstrap_lock_probe(id bigint)`); err != nil {
		t.Fatal(err)
	}

	holder, err := db.acquireBootstrapLifecycleLock(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	waiterCtx, cancelWaiter := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelWaiter()
	waiterResult := make(chan struct {
		conn *pgx.Conn
		err  error
	}, 1)
	go func() {
		conn, acquireErr := db.acquireBootstrapLifecycleLock(waiterCtx)
		waiterResult <- struct {
			conn *pgx.Conn
			err  error
		}{conn: conn, err: acquireErr}
	}()

	// Wait until both the holder and waiter have attempted the nonblocking
	// query. Their last query remains visible while each connection is idle
	// between attempts, making this deterministic without a timing-only sleep.
	seenCtx, cancelSeen := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelSeen()
	for {
		var seen int
		err := db.pool.QueryRow(seenCtx, `
select count(*)::int
from pg_stat_activity
where datname=current_database()
  and query ~ '^select pg_try_advisory_lock'
  and query like '%go-storage:bootstrap-lifecycle%'`).Scan(&seen)
		if err != nil {
			releaseBootstrapLifecycleLock(holder)
			t.Fatal(err)
		}
		if seen >= 2 {
			break
		}
		select {
		case <-seenCtx.Done():
			releaseBootstrapLifecycleLock(holder)
			t.Fatal("bootstrap lifecycle waiter did not begin polling")
		case <-time.After(10 * time.Millisecond):
		}
	}

	indexCtx, cancelIndex := context.WithTimeout(t.Context(), 3*time.Second)
	_, indexErr := db.pool.Exec(indexCtx, `create index concurrently bootstrap_lock_probe_idx on public.bootstrap_lock_probe(id)`)
	cancelIndex()
	releaseBootstrapLifecycleLock(holder)
	waiter := <-waiterResult
	if waiter.conn != nil {
		releaseBootstrapLifecycleLock(waiter.conn)
	}
	if waiter.err != nil {
		t.Fatalf("waiting lifecycle lock: %v", waiter.err)
	}
	if indexErr != nil {
		t.Fatalf("CREATE INDEX CONCURRENTLY was blocked by lifecycle waiter: %v", indexErr)
	}
}

func TestQueueBootstrapRevalidatesSourceAfterExecutionLockIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	attacker, err := db.pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = attacker.Rollback(context.Background()) }()
	if _, err := attacker.Exec(t.Context(), `select pg_advisory_xact_lock(hashtextextended('go-storage:bootstrap',0))`); err != nil {
		t.Fatal(err)
	}

	waiterCtx, cancelWaiter := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancelWaiter()
	result := make(chan error, 1)
	go func() { result <- db.BootstrapQueue(waiterCtx) }()

	// Observe the migration transaction waiting on the execution lock. This is
	// the exact check/use boundary: the attacker commits a shape change before
	// the waiter acquires the lock, so the lock-scoped revalidation must reject
	// it without executing CREATE OR REPLACE or marker updates.
	seenCtx, cancelSeen := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelSeen()
	for {
		var waiting bool
		err := db.pool.QueryRow(seenCtx, `select exists(
  select 1 from pg_stat_activity
  where datname=current_database() and state='active' and wait_event_type='Lock'
    and query like '%pg_advisory_xact_lock%go-storage:bootstrap%'
)`).Scan(&waiting)
		if err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case <-seenCtx.Done():
			t.Fatal("queue Bootstrap did not wait for the execution advisory lock")
		case <-time.After(10 * time.Millisecond):
		}
	}

	if _, err := attacker.Exec(t.Context(), `
create or replace function pgboss_v10.delete_queue(queue_name text)
returns void language plpgsql as $function$ begin null; end $function$`); err != nil {
		t.Fatal(err)
	}
	if err := attacker.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}

	bootstrapErr := <-result
	if bootstrapErr == nil || !strings.Contains(bootstrapErr.Error(), "incompatible or foreign") {
		t.Fatalf("BootstrapQueue() after lock-wait source drift = %v, want incompatible refusal", bootstrapErr)
	}
	var body, marker string
	if err := db.pool.QueryRow(t.Context(), `select
  (select btrim(prosrc) from pg_proc where oid='pgboss_v10.delete_queue(text)'::regprocedure),
  (select version from pgboss_v10.go_storage_queue_identity where singleton=true)`).Scan(&body, &marker); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(body, "begin null; end") || marker != CurrentBootstrapVersion {
		t.Fatalf("refused queue migration mutated state: body=%q marker=%q", body, marker)
	}
}

func TestBootstrapSerializesEntireLifecycleAcrossSingleConnectionReplicaPoolsIntegration(t *testing.T) {
	disposable := newDisposableMigrationDatabase(t)
	var indexBefore string
	if err := disposable.pool.QueryRow(t.Context(), `select coalesce(to_regclass('storage.idx_objects_bucket_id_name')::text,'')`).Scan(&indexBefore); err != nil {
		t.Fatalf("inspect S3 listing index before Bootstrap: %v", err)
	}
	if indexBefore != "" {
		t.Fatalf("S3 listing index exists before Bootstrap: %q", indexBefore)
	}
	one := 1
	const replicas = 3
	pools := make([]*Pool, 0, replicas)
	var disposableDatabase string
	if err := disposable.pool.QueryRow(t.Context(), `select current_database()`).Scan(&disposableDatabase); err != nil {
		t.Fatal(err)
	}
	for range replicas {
		replicaConfig := disposable.pool.Config().Copy()
		replicaConfig.MaxConns = int32(one)
		replicaPool, err := pgxpool.NewWithConfig(t.Context(), replicaConfig)
		if err != nil {
			t.Fatalf("open single-connection replica pool: %v", err)
		}
		if err := replicaPool.Ping(t.Context()); err != nil {
			replicaPool.Close()
			t.Fatalf("ping single-connection replica pool: %v", err)
		}
		db := &Pool{pool: replicaPool}
		t.Cleanup(db.Close)
		if db.MaxConnections() != 1 {
			t.Fatalf("MaxConnections() = %d, want 1", db.MaxConnections())
		}
		var replicaDatabase string
		if err := db.pool.QueryRow(t.Context(), `select current_database()`).Scan(&replicaDatabase); err != nil {
			t.Fatal(err)
		}
		if replicaDatabase != disposableDatabase {
			t.Fatalf("replica database = %q, want disposable database %q", replicaDatabase, disposableDatabase)
		}
		pools = append(pools, db)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	const callersPerReplica = 2
	const callers = replicas * callersPerReplica
	start := make(chan struct{})
	errorsCh := make(chan error, callers)
	var wg sync.WaitGroup
	for _, db := range pools {
		for range callersPerReplica {
			wg.Add(1)
			go func(db *Pool) {
				defer wg.Done()
				<-start
				errorsCh <- db.Bootstrap(ctx)
			}(db)
		}
	}
	close(start)
	wg.Wait()
	close(errorsCh)
	for bootstrapErr := range errorsCh {
		if bootstrapErr != nil {
			t.Errorf("concurrent Bootstrap() = %v", bootstrapErr)
		}
	}
	if t.Failed() {
		var queueNamespace, queueIdentity, storageMarker string
		diagErr := disposable.pool.QueryRow(t.Context(), `select
  coalesce(to_regnamespace('pgboss_v10')::text,''),
  coalesce(to_regclass('pgboss_v10.go_storage_queue_identity')::text,''),
  coalesce((select version from storage.admin_tenant_migrations where tenant_id='default'),'')`).Scan(&queueNamespace, &queueIdentity, &storageMarker)
		t.Logf("failed concurrent state: queueNamespace=%q queueIdentity=%q storageMarker=%q queryErr=%v", queueNamespace, queueIdentity, storageMarker, diagErr)
		return
	}
	if err := pools[0].RequireCurrentBootstrap(t.Context()); err != nil {
		t.Fatalf("RequireCurrentBootstrap() after concurrent calls = %v", err)
	}
	if err := pools[0].Super(t.Context(), func(tx pgx.Tx) error {
		var valid, ready bool
		var definition string
		if err := tx.QueryRow(t.Context(), `
select i.indisvalid,i.indisready,pg_get_indexdef(i.indexrelid)
from pg_index i
where i.indexrelid=to_regclass('storage.idx_objects_bucket_id_name')`).Scan(&valid, &ready, &definition); err != nil {
			return err
		}
		if !valid || !ready {
			t.Fatalf("concurrently-created S3 listing index valid=%t ready=%t, want both true", valid, ready)
		}
		if !strings.Contains(definition, ` ON storage.objects USING btree (bucket_id, name COLLATE "C")`) {
			t.Fatalf("concurrently-created S3 listing index definition = %q", definition)
		}
		var count int
		if err := tx.QueryRow(t.Context(), `
select count(*)::int from storage.admin_tenant_migrations
where tenant_id='default' and version=$1 and status='COMPLETED'`, CurrentBootstrapVersion).Scan(&count); err != nil {
			return err
		}
		if count != 1 {
			t.Fatalf("completed bootstrap markers = %d, want 1", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
