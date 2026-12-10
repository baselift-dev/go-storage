package database

import "testing"

func TestPgBossTriggerShapeRejectsDriftIntegration(t *testing.T) {
	for _, test := range []struct {
		name  string
		drift string
	}{
		{
			name: "archive update trigger limited to columns",
			drift: `
select pgboss_v10.create_queue('trigger-update-columns','{"policy":"exactly_once"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name
  from pgboss_v10.queue q where q.name='trigger-update-columns';
  execute format('drop trigger archive_exactly_once_trigger_update on pgboss_v10.%I',partition_name);
  execute format('create trigger archive_exactly_once_trigger_update after update of priority on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()',partition_name);
end
$drift$`,
		},
		{
			name: "extra trigger on core table",
			drift: `create trigger unexpected_queue_trigger
after update on pgboss_v10.queue for each row
execute function pgboss_v10.archive_exactly_once_job()`,
		},
		{
			name: "extra trigger on queue partition",
			drift: `
select pgboss_v10.create_queue('trigger-extra-partition','{"policy":"singleton"}'::json);
do $drift$
declare partition_name text;
begin
  select q.partition_name into partition_name
  from pgboss_v10.queue q where q.name='trigger-extra-partition';
  execute format('create trigger unexpected_partition_trigger after update on pgboss_v10.%I for each row execute function pgboss_v10.archive_exactly_once_job()',partition_name);
end
$drift$`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newDisposableMigrationDatabase(t)
			if _, err := db.pool.Exec(t.Context(), `create extension if not exists pgcrypto`); err != nil {
				t.Fatal(err)
			}
			if err := db.BootstrapQueue(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := db.pool.Exec(t.Context(), test.drift); err != nil {
				t.Fatal(err)
			}

			current, err := db.queueV25ShapeCurrent(t.Context(), false)
			if err != nil {
				t.Fatal(err)
			}
			if current {
				t.Fatal("queueV25ShapeCurrent accepted trigger drift")
			}
			for name, check := range map[string]func() error{
				"queue bootstrap": func() error { return db.BootstrapQueue(t.Context()) },
				"queue readiness": func() error { return db.RequireQueueReady(t.Context()) },
			} {
				t.Run(name, func(t *testing.T) {
					if err := check(); err == nil {
						t.Fatal("trigger drift was accepted")
					}
				})
			}
		})
	}
}
