package queue

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test owns queue rows in GO_STORAGE_TEST_DATABASE_URL. Point it at a
// disposable database; it deliberately exercises pg-boss crash recovery.
func TestExpiredActiveJobsAreRecoveredIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(db, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3})

	markers := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, err := tx.Exec(context.Background(), `delete from pgboss_v10.job where data->>'marker'=any($1::text[])`, markers)
			return err
		})
	})

	enqueue := func(marker string, retryLimit, retryCount int, expired bool) uuid.UUID {
		t.Helper()
		raw, err := json.Marshal(map[string]string{"marker": marker})
		if err != nil {
			t.Fatal(err)
		}
		if err := q.enqueueWithOptions(t.Context(), WebhookQueueName, raw, "", retryLimit, 0); err != nil {
			t.Fatal(err)
		}
		var id uuid.UUID
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			started := "clock_timestamp()"
			if expired {
				started = "clock_timestamp()-interval '2 hours'"
			}
			return tx.QueryRow(t.Context(), `
update pgboss_v10.job
set state='active',retry_count=$2,started_on=`+started+`,expire_in=interval '1 hour'
where name=$1 and data->>'marker'=$3
returning id`, WebhookQueueName, retryCount, marker).Scan(&id)
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}

	retryID := enqueue(markers[0], 3, 1, true)
	failedID := enqueue(markers[1], 1, 1, true)
	liveID := enqueue(markers[2], 3, 1, false)

	var recovered int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var err error
		recovered, err = recoverExpiredActiveTx(t.Context(), tx, []string{WebhookQueueName}, 16)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if recovered != 2 {
		t.Fatalf("recovered jobs = %d, want 2", recovered)
	}

	assertState := func(id uuid.UUID, want string, completed bool) {
		t.Helper()
		var state string
		var hasCompleted bool
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `
select state::text,completed_on is not null
from pgboss_v10.job where name=$1 and id=$2`, WebhookQueueName, id).Scan(&state, &hasCompleted)
		}); err != nil {
			t.Fatal(err)
		}
		if state != want || hasCompleted != completed {
			t.Fatalf("job %s state/completed = %s/%v, want %s/%v", id, state, hasCompleted, want, completed)
		}
	}
	assertState(retryID, "retry", false)
	assertState(failedID, "failed", true)
	assertState(liveID, "active", false)

	var deadLetters int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select count(*)::int from pgboss_v10.job
where name=$1 and data->>'marker'=$2`, WebhookQueueName+"-dead-letter", markers[1]).Scan(&deadLetters)
	}); err != nil {
		t.Fatal(err)
	}
	if deadLetters != 1 {
		t.Fatalf("dead-letter jobs = %d, want 1", deadLetters)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		got, err := recoverExpiredActiveTx(t.Context(), tx, []string{WebhookQueueName}, 16)
		if err == nil && got != 0 {
			t.Fatalf("second recovery count = %d, want 0", got)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// Leave enough clock separation that an accidental now()/clock_timestamp()
	// boundary mistake cannot make the live lease appear expired.
	time.Sleep(time.Millisecond)
}

func TestStaleWorkerCannotFinishReclaimedAttemptIntegration(t *testing.T) {
	db, _ := newDisposableTenantQueueDatabase(t, "attempt_fence")
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(db, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3})
	marker := uuid.NewString()
	raw, _ := json.Marshal(map[string]string{"marker": marker})
	if err := q.enqueueWithOptions(t.Context(), WebhookQueueName, raw, "", 3, 0); err != nil {
		t.Fatal(err)
	}
	claimed, err := q.claim(t.Context(), 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("first claim = %#v, %v", claimed, err)
	}
	stale := claimed[0]
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
update pgboss_v10.job
set started_on=clock_timestamp()-interval '2 hours',expire_in=interval '1 hour',retry_delay=0
where name=$1 and id=$2 and state='active'
returning started_on`, stale.Name, stale.ID).Scan(&stale.StartedOn)
	}); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := q.claim(t.Context(), 1)
	if err != nil || len(reclaimed) != 1 || reclaimed[0].ID != stale.ID {
		t.Fatalf("reclaimed attempt = %#v, %v", reclaimed, err)
	}
	fresh := reclaimed[0]
	if fresh.StartedOn.Equal(stale.StartedOn) {
		t.Fatal("reclaimed attempt reused stale execution timestamp")
	}
	if err := q.complete(t.Context(), stale); err != nil {
		t.Fatal(err)
	}
	// PostgreSQL jsonb rejects a JSON \u0000 escape. Exercise the queue-boundary
	// sanitizer even though this stale attempt no longer owns the row.
	if err := q.fail(t.Context(), stale, errors.New("stale\x00attempt")); err != nil {
		t.Fatal(err)
	}
	var state string
	var started time.Time
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select state::text,started_on from pgboss_v10.job where name=$1 and id=$2`, fresh.Name, fresh.ID).Scan(&state, &started)
	}); err != nil {
		t.Fatal(err)
	}
	if state != "active" || !started.Equal(fresh.StartedOn) {
		t.Fatalf("fresh attempt after stale completion = %s/%s, want active/%s", state, started, fresh.StartedOn)
	}
	if err := q.complete(t.Context(), fresh); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select state::text from pgboss_v10.job where name=$1 and id=$2`, fresh.Name, fresh.ID).Scan(&state)
	}); err != nil {
		t.Fatal(err)
	}
	if state != "completed" {
		t.Fatalf("fresh attempt state = %s, want completed", state)
	}
}

func TestFailureMessageWithNULPersistsAsJSONBIntegration(t *testing.T) {
	db, _ := newDisposableTenantQueueDatabase(t, "failure_jsonb")
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(db, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 3})
	raw, err := json.Marshal(map[string]string{"marker": uuid.NewString()})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.enqueueWithOptions(t.Context(), WebhookQueueName, raw, "", 3, 0); err != nil {
		t.Fatal(err)
	}
	claimed, err := q.claim(t.Context(), 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %#v, %v", claimed, err)
	}
	if err := q.fail(t.Context(), claimed[0], errors.New("left\x00right")); err != nil {
		t.Fatalf("persist sanitized failure: %v", err)
	}

	var state, message string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select state::text,output #>> '{value,message}'
from pgboss_v10.job where name=$1 and id=$2`, claimed[0].Name, claimed[0].ID).Scan(&state, &message)
	}); err != nil {
		t.Fatal(err)
	}
	if state != "retry" || message != `left\x00right` {
		t.Fatalf("failed job state/message = %q/%q, want retry/%q", state, message, `left\x00right`)
	}
}

func TestExactlyOnceTerminalJobsArchiveAndDeadLetterIntegration(t *testing.T) {
	db, _ := newDisposableTenantQueueDatabase(t, "exact_archive")
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(db, config.Config{PGQueueEnabled: true, PGQueueRetryLimit: 0})
	queueName := "exact-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	deadLetter := queueName + "-dead-letter"

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if err := ensureQueueTx(t.Context(), tx, deadLetter, "standard", 0, ""); err != nil {
			return err
		}
		return ensureQueueTx(t.Context(), tx, queueName, "exactly_once", 0, deadLetter)
	}); err != nil {
		t.Fatalf("create exactly-once queue: %v", err)
	}

	var triggerCount int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `
select count(*)::int
from pg_trigger t
join pgboss_v10.queue q on t.tgrelid=to_regclass(format('pgboss_v10.%I',q.partition_name))
where q.name=$1 and t.tgname in ('archive_exactly_once_trigger_insert','archive_exactly_once_trigger_update')
  and not t.tgisinternal`, queueName).Scan(&triggerCount)
	}); err != nil {
		t.Fatal(err)
	}
	if triggerCount != 2 {
		t.Fatalf("exactly-once archive triggers = %d, want 2", triggerCount)
	}

	seedActive := func(marker string, expired bool) Job {
		t.Helper()
		job := Job{Name: queueName, RetryLimit: 0, RetryCount: 0, DeadLetter: deadLetter}
		if err := db.Super(t.Context(), func(tx pgx.Tx) error {
			started := "clock_timestamp()"
			if expired {
				started = "clock_timestamp()-interval '2 hours'"
			}
			return tx.QueryRow(t.Context(), `
insert into pgboss_v10.job(
  name,data,state,retry_limit,retry_count,retry_delay,retry_backoff,started_on,
  expire_in,dead_letter,policy,keep_until
)
values($1,jsonb_build_object('marker',$2::text),'active',0,0,0,false,`+started+`,
       interval '1 hour',$3,'exactly_once',now()+interval '14 days')
returning id,started_on`, queueName, marker, deadLetter).Scan(&job.ID, &job.StartedOn)
		}); err != nil {
			t.Fatal(err)
		}
		return job
	}

	completed := seedActive("completed", false)
	if err := q.complete(t.Context(), completed); err != nil {
		t.Fatalf("complete exactly-once job: %v", err)
	}
	failed := seedActive("failed", false)
	if err := q.fail(t.Context(), failed, errors.New("terminal failure")); err != nil {
		t.Fatalf("fail exactly-once job: %v", err)
	}
	seedActive("expired", true)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		count, err := recoverExpiredActiveTx(t.Context(), tx, []string{queueName}, 8)
		if err == nil && count != 1 {
			t.Fatalf("recovered exactly-once jobs = %d, want 1", count)
		}
		return err
	}); err != nil {
		t.Fatalf("recover expired exactly-once job: %v", err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var hot, archivedCompleted, archivedFailed, deadLetters int
		if err := tx.QueryRow(t.Context(), `
select
  (select count(*)::int from pgboss_v10.job where name=$1),
  (select count(*)::int from pgboss_v10.archive where name=$1 and state='completed' and data->>'marker'='completed'),
  (select count(*)::int from pgboss_v10.archive where name=$1 and state='failed' and data->>'marker' in ('failed','expired')),
  (select count(*)::int from pgboss_v10.job where name=$2 and data->>'marker' in ('failed','expired'))`,
			queueName, deadLetter).Scan(&hot, &archivedCompleted, &archivedFailed, &deadLetters); err != nil {
			return err
		}
		if hot != 0 || archivedCompleted != 1 || archivedFailed != 2 || deadLetters != 2 {
			t.Fatalf("exactly-once lifecycle hot/completed/failed/dlq = %d/%d/%d/%d, want 0/1/2/2",
				hot, archivedCompleted, archivedFailed, deadLetters)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
