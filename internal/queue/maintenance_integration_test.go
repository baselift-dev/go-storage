package queue

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

func TestPgBossMaintenanceArchivesAndPurgesBoundedBatchesIntegration(t *testing.T) {
	db, _ := newDisposableTenantQueueDatabase(t, "maintenance")
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	q := New(db, config.Config{PGQueueEnabled: true})
	queueName := "maintenance-standard"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if err := ensureQueueTx(t.Context(), tx, queueName, "standard", 0, ""); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into pgboss_v10.job(name,data,state,policy,completed_on,keep_until)
values
  ($1,'{"marker":"old-1"}','completed','standard',now()-interval '3 hours',now()+interval '1 day'),
  ($1,'{"marker":"old-2"}','failed','standard',now()-interval '3 hours',now()+interval '1 day'),
	  ($1,'{"marker":"fresh"}','completed','standard',now()-interval '1 minute',now()+interval '1 day')`, queueName); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `insert into pgboss_v10.archive(
  id,name,priority,data,state,retry_limit,retry_count,retry_delay,retry_backoff,
  start_after,expire_in,created_on,completed_on,keep_until,policy,archived_on
)
values(gen_random_uuid(),$1,0,'{"marker":"expired-archive"}','completed',0,0,0,false,
	       now(),interval '1 hour',now()-interval '4 days',now()-interval '4 days',now(),'standard',now()-interval '3 days')`, queueName); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `update pgboss_v10.version set maintained_on=null where version=25`)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	archived, dropped, err := q.maintainPgBoss(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if archived != 1 || dropped != 1 {
		t.Fatalf("first bounded maintenance archived/dropped = %d/%d, want 1/1", archived, dropped)
	}
	// Override the five-minute replica fence to exercise the second bounded
	// page without a timing-dependent sleep.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `update pgboss_v10.version set maintained_on=null where version=25`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	archived, dropped, err = q.maintainPgBoss(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if archived != 1 || dropped != 0 {
		t.Fatalf("second bounded maintenance archived/dropped = %d/%d, want 1/0", archived, dropped)
	}

	var hotOld, hotFresh, archivedOld, expiredArchive int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
  (select count(*)::int from pgboss_v10.job where name=$1 and data->>'marker' like 'old-%'),
  (select count(*)::int from pgboss_v10.job where name=$1 and data->>'marker'='fresh'),
  (select count(*)::int from pgboss_v10.archive where name=$1 and data->>'marker' like 'old-%'),
  (select count(*)::int from pgboss_v10.archive where name=$1 and data->>'marker'='expired-archive')`, queueName).
			Scan(&hotOld, &hotFresh, &archivedOld, &expiredArchive)
	}); err != nil {
		t.Fatal(err)
	}
	if hotOld != 0 || hotFresh != 1 || archivedOld != 2 || expiredArchive != 0 {
		t.Fatalf("maintenance hotOld/hotFresh/archivedOld/expiredArchive = %d/%d/%d/%d, want 0/1/2/0",
			hotOld, hotFresh, archivedOld, expiredArchive)
	}
}
