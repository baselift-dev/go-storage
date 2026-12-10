package database

import (
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestBootstrapRepairsLegacyBucketCascadeConstraintsIntegration(t *testing.T) {
	db := newDisposableMigrationDatabase(t)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	// Simulate the early Go schema that used CASCADE for bucket children.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		for _, statement := range []string{
			`alter table storage.objects drop constraint objects_bucket_id_fkey`,
			`alter table storage.objects add constraint objects_bucket_id_fkey foreign key(bucket_id) references storage.buckets(id) on delete cascade`,
			`alter table storage.tus_uploads drop constraint tus_uploads_bucket_id_fkey`,
			`alter table storage.tus_uploads add constraint tus_uploads_bucket_id_fkey foreign key(bucket_id) references storage.buckets(id) on delete cascade`,
			`alter table storage.s3_multipart_uploads drop constraint s3_multipart_uploads_bucket_id_fkey`,
			`alter table storage.s3_multipart_uploads add constraint s3_multipart_uploads_bucket_id_fkey foreign key(bucket_id) references storage.buckets(id) on delete cascade`,
		} {
			if _, err := tx.Exec(t.Context(), statement); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RepairBootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		rows, err := tx.Query(t.Context(), `
select c.conrelid::regclass::text,c.conname,c.confdeltype::text
from pg_constraint c
where c.contype='f' and c.confrelid='storage.buckets'::regclass
  and c.conrelid in (
    'storage.objects'::regclass,
    'storage.tus_uploads'::regclass,
    'storage.s3_multipart_uploads'::regclass,
    'storage.s3_multipart_uploads_parts'::regclass)
order by 1,2`)
		if err != nil {
			return err
		}
		defer rows.Close()
		count := 0
		for rows.Next() {
			var relation, name, action string
			if err := rows.Scan(&relation, &name, &action); err != nil {
				return err
			}
			count++
			if action != "a" {
				t.Fatalf("%s.%s delete action = %q, want NO ACTION", relation, name, action)
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if count != 4 {
			t.Fatalf("bucket foreign keys = %d, want 4", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	bucket := "fk-" + uuid.NewString()
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into storage.objects(bucket_id,name,version) values($1,'hidden','v1')`, bucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `delete from storage.buckets where id=$1`, bucket)
		return err
	}); err == nil {
		t.Fatal("bucket delete unexpectedly cascaded through object metadata")
	}
	var remaining int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from storage.objects where bucket_id=$1`, bucket).Scan(&remaining)
	}); err != nil {
		t.Fatal(err)
	}
	if remaining != 1 {
		t.Fatalf("objects remaining after rejected bucket delete = %d, want 1", remaining)
	}
}
