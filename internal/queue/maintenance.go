package queue

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

const (
	// Terminal object-cleanup jobs are produced at the foreground object rate.
	// Keep the maintenance budget comfortably above the supported acceptance
	// peak without turning one maintenance transaction into an unbounded sweep.
	// 4096 rows/minute is about 68 rows/second for each queue database.
	pgBossMaintenanceBatchSize = 4096
	pgBossMaintenanceInterval  = time.Minute
)

// maintainPgBoss implements the bounded hot-table archive/purge portion of
// pg-boss supervision. The version-row fence matches pg-boss's single
// maintainer model across replicas; SKIP LOCKED and a hard limit keep each
// cycle from monopolizing a busy queue database.
func (q *Queue) maintainPgBoss(ctx context.Context, limit int) (archived, dropped int64, err error) {
	if q == nil || q.queueDB == nil {
		return 0, 0, fmt.Errorf("queue database is not configured")
	}
	if limit < 1 {
		limit = pgBossMaintenanceBatchSize
	}
	archiveSeconds := q.cfg.PGQueueArchiveCompletedAfterSeconds
	if archiveSeconds < 1 {
		archiveSeconds = config.DefaultPGQueueArchiveCompletedAfterSeconds
	}
	deleteHours := q.cfg.PGQueueDeleteAfterHours
	if deleteHours < 1 {
		deleteDays := q.cfg.PGQueueDeleteAfterDays
		if deleteDays < 1 {
			deleteDays = config.DefaultPGQueueDeleteAfterDays
		}
		deleteHours = deleteDays * 24
	}
	err = q.queueDB.Super(ctx, func(tx pgx.Tx) error {
		var claimed bool
		if err := tx.QueryRow(ctx, `with claim as (
	  update pgboss_v10.version
	  set maintained_on=clock_timestamp()
	  where version=25 and (maintained_on is null or
	    maintained_on<clock_timestamp()-($1::bigint*interval '1 microsecond'))
	  returning 1
	)
select exists(select 1 from claim)`, pgBossMaintenanceInterval.Microseconds()).Scan(&claimed); err != nil {
			return err
		}
		if !claimed {
			return nil
		}

		command, err := tx.Exec(ctx, `
with candidates as materialized (
  select name,id
  from pgboss_v10.job
	where (state<>'failed' and completed_on<clock_timestamp()-($2::integer*interval '1 second'))
	   or (state='failed' and completed_on<clock_timestamp()-($2::integer*interval '1 second'))
     or (state<'active' and keep_until<clock_timestamp())
  order by coalesce(completed_on,keep_until),name,id
  for update skip locked
  limit $1
), archived_rows as (
  delete from pgboss_v10.job job
  using candidates candidate
  where job.name=candidate.name and job.id=candidate.id
  returning job.*
)
insert into pgboss_v10.archive(
  id,name,priority,data,state,retry_limit,retry_count,retry_delay,retry_backoff,
  start_after,started_on,singleton_key,singleton_on,expire_in,created_on,completed_on,
  keep_until,dead_letter,policy,output
)
select id,name,priority,data,state,retry_limit,retry_count,retry_delay,retry_backoff,
       start_after,started_on,singleton_key,singleton_on,expire_in,created_on,completed_on,
       keep_until,dead_letter,policy,output
from archived_rows
on conflict do nothing`, limit, archiveSeconds)
		if err != nil {
			return err
		}
		archived = command.RowsAffected()

		command, err = tx.Exec(ctx, `
with expired as materialized (
  select name,id from pgboss_v10.archive
	where archived_on<clock_timestamp()-($2::integer*interval '1 hour')
  order by archived_on,name,id
  for update skip locked
  limit $1
)
delete from pgboss_v10.archive archive
using expired
where archive.name=expired.name and archive.id=expired.id`, limit, deleteHours)
		if err != nil {
			return err
		}
		dropped = command.RowsAffected()
		return nil
	})
	if err != nil {
		return 0, 0, fmt.Errorf("maintain pg-boss archive: %w", err)
	}
	return archived, dropped, nil
}
