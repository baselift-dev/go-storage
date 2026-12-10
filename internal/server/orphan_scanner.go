package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/queue"
)

const adminOrphanPageSize = 1000

var adminOrphanTableName = regexp.MustCompile(`^storage\._s3_remote_keys_[0-9]+$`)

type adminOrphanObject struct {
	Name    string `json:"name"`
	Size    int64  `json:"size"`
	Version string `json:"version,omitempty"`
}

type adminOrphanBackend interface {
	blob.Store
	blob.ListStore
}

type adminOrphanScanner struct {
	db                   *database.Pool
	backend              adminOrphanBackend
	tenant               string
	bucket               string
	fileVersionSeparator bool
	tableName            string
	tableSQL             string
	snapshotToken        uuid.UUID
	backup               *queue.Queue
}

func newAdminOrphanScanner(ctx context.Context, server *Server, tenant, bucket, tableName string) (*adminOrphanScanner, error) {
	databaseURL, err := server.adminTenantDatabaseURLContext(ctx, tenant)
	if err != nil {
		return nil, err
	}
	tenantDB, err := database.Open(ctx, databaseURL)
	if err != nil {
		return nil, err
	}
	backendStore, err := blob.New(server.config)
	if err != nil {
		tenantDB.Close()
		return nil, err
	}
	backend, ok := backendStore.(adminOrphanBackend)
	if !ok {
		tenantDB.Close()
		return nil, errors.New("configured storage backend does not support object listing")
	}
	scanner := &adminOrphanScanner{
		db: tenantDB, backend: backend, tenant: tenant, bucket: bucket,
		fileVersionSeparator: server.config.TUSUseFileVersionSeparator,
		backup:               server.controlQueue(server.config),
	}
	if tableName != "" {
		if err := scanner.useTable(tableName); err != nil {
			tenantDB.Close()
			return nil, err
		}
	}
	return scanner, nil
}

func (s *adminOrphanScanner) close() { s.db.Close() }

func (s *adminOrphanScanner) useTable(name string) error {
	if !adminOrphanTableName.MatchString(name) {
		return errors.New("tmpTable must match storage._s3_remote_keys_<timestamp>")
	}
	parts := strings.Split(name, ".")
	s.tableName = name
	s.tableSQL = pgx.Identifier{parts[0], parts[1]}.Sanitize()
	return nil
}

func (s *adminOrphanScanner) createAndSync(ctx context.Context, before time.Time) error {
	if err := s.dropStaleTables(ctx); err != nil {
		return err
	}
	base := time.Now().UnixMilli()
	created := false
	for attempt := int64(0); attempt < 100; attempt++ {
		name := fmt.Sprintf("storage._s3_remote_keys_%d", base+attempt)
		if err := s.useTable(name); err != nil {
			return err
		}
		token := uuid.New()
		err := s.db.Super(ctx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, fmt.Sprintf(`create unlogged table %s (
				key text collate "C" primary key,
				size bigint not null,
				snapshot_token uuid not null,
				is_marker boolean not null default false
			)`, s.tableSQL)); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, fmt.Sprintf(`insert into %s(key,size,snapshot_token,is_marker) values('',0,$1,true)`, s.tableSQL), token); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `insert into storage.s3_orphan_scan_snapshots
				(table_name,tenant_id,bucket_id,before_at,snapshot_token)
				values($1,$2,$3,$4,$5)`, s.tableName, s.tenant, s.bucket, before, token)
			return err
		})
		if err == nil {
			s.snapshotToken = token
			created = true
			break
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42P07" || attempt == 99 {
			return err
		}
	}
	if !created {
		return errors.New("failed to create orphan snapshot")
	}

	prefix := s.physicalPrefix()
	cursor := ""
	for {
		objects, next, err := s.backend.ListPage(ctx, prefix, cursor, adminOrphanPageSize)
		if err != nil {
			return err
		}
		keys := make([]string, 0, len(objects))
		sizes := make([]int64, 0, len(objects))
		for _, object := range objects {
			if !object.LastModified.Before(before) || isAdminOrphanSidecar(object.Key) {
				continue
			}
			key := strings.TrimPrefix(object.Key, prefix)
			if key == "" || key == object.Key {
				continue
			}
			keys = append(keys, key)
			sizes = append(sizes, object.Size)
		}
		if len(keys) > 0 {
			if err := s.db.Super(ctx, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, fmt.Sprintf(`insert into %s(key,size,snapshot_token,is_marker)
					select key,size,$3,false from unnest($1::text[],$2::bigint[]) as remote(key,size)
					on conflict do nothing`, s.tableSQL), keys, sizes, s.snapshotToken)
				return err
			}); err != nil {
				return err
			}
		}
		if next == "" {
			return s.completeSnapshot(ctx)
		}
		if next <= cursor {
			return errors.New("storage backend returned a non-advancing list cursor")
		}
		cursor = next
	}
}

func (s *adminOrphanScanner) completeSnapshot(ctx context.Context) error {
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		var rows int64
		if err := tx.QueryRow(ctx, fmt.Sprintf(`select count(*)::bigint from %s where not is_marker and snapshot_token=$1`, s.tableSQL), s.snapshotToken).Scan(&rows); err != nil {
			return err
		}
		command, err := tx.Exec(ctx, `update storage.s3_orphan_scan_snapshots
			set expected_rows=$2,completed_at=clock_timestamp()
			where table_name=$1 and snapshot_token=$3 and completed_at is null`, s.tableName, rows, s.snapshotToken)
		if err != nil {
			return err
		}
		if command.RowsAffected() != 1 {
			return errors.New("orphan snapshot manifest changed before completion")
		}
		return nil
	})
}

func (s *adminOrphanScanner) dropStaleTables(ctx context.Context) error {
	staleBefore := time.Now().Add(-24 * time.Hour).UnixMilli()
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select c.relname
			from pg_class c join pg_namespace n on n.oid=c.relnamespace
			where n.nspname='storage' and c.relkind='r' and c.relpersistence='u'
			and c.relname ~ '^_s3_remote_keys_([0-9]{13})$'
			and (regexp_match(c.relname,'^_s3_remote_keys_([0-9]{13})$'))[1]::bigint < $1`, staleBefore)
		if err != nil {
			return err
		}
		var names []string
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			names = append(names, name)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, name := range names {
			qualified := "storage." + name
			if _, err := tx.Exec(ctx, "drop table if exists "+pgx.Identifier{"storage", name}.Sanitize()); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `delete from storage.s3_orphan_scan_snapshots where table_name=$1`, qualified); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `delete from storage.s3_orphan_scan_snapshots where created_at < clock_timestamp()-interval '24 hours'`)
		if err != nil {
			return err
		}
		return nil
	})
}

func isAdminOrphanSidecar(key string) bool {
	return strings.HasSuffix(key, ".info") || strings.HasSuffix(key, ".meta")
}

func (s *adminOrphanScanner) physicalPrefix() string {
	return s.tenant + "/" + s.bucket + "/"
}

func (s *adminOrphanScanner) physicalKey(name, version string) string {
	if version == "" {
		return name
	}
	if s.fileVersionSeparator {
		return name + "-$v-" + version
	}
	return name + "/" + version
}

func (s *adminOrphanScanner) splitPhysicalKey(key string) (string, string) {
	if s.fileVersionSeparator {
		if index := strings.LastIndex(key, "-$v-"); index >= 0 {
			return key[:index], key[index+4:]
		}
		return key, ""
	}
	if index := strings.LastIndexByte(key, '/'); index >= 0 {
		return key[:index], key[index+1:]
	}
	return key, ""
}

func (s *adminOrphanScanner) drop(ctx context.Context) error {
	if s.tableSQL == "" {
		return nil
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, fmt.Sprintf("drop table if exists %s", s.tableSQL)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `delete from storage.s3_orphan_scan_snapshots where table_name=$1`, s.tableName)
		return err
	})
}

// validateSnapshot verifies that a reusable unlogged key cache is still the
// exact completed snapshot recorded by its logged manifest. When before is
// nil, the manifest cutoff is returned so a list-then-delete workflow does not
// accidentally substitute a newer default cutoff.
func (s *adminOrphanScanner) validateSnapshot(ctx context.Context, before *time.Time) (time.Time, error) {
	var tenant, bucket string
	var storedBefore time.Time
	var token uuid.UUID
	var expected int64
	var completed *time.Time
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select tenant_id,bucket_id,before_at,snapshot_token,expected_rows,completed_at
			from storage.s3_orphan_scan_snapshots where table_name=$1`, s.tableName).
			Scan(&tenant, &bucket, &storedBefore, &token, &expected, &completed)
	})
	if err != nil {
		return time.Time{}, errors.New("tmpTable has no valid snapshot manifest")
	}
	if tenant != s.tenant || bucket != s.bucket || completed == nil ||
		(before != nil && storedBefore.UnixMicro() != before.UnixMicro()) {
		return time.Time{}, errors.New("tmpTable snapshot does not match tenant, bucket, or before cutoff")
	}
	var rows, markers, foreignTokens int64
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, fmt.Sprintf(`select
			count(*) filter(where not is_marker),
			count(*) filter(where is_marker and snapshot_token=$1),
			count(*) filter(where snapshot_token<>$1)
			from %s`, s.tableSQL), token).Scan(&rows, &markers, &foreignTokens)
	})
	if err != nil || rows != expected || markers != 1 || foreignTokens != 0 {
		return time.Time{}, errors.New("tmpTable snapshot is incomplete or was invalidated by database recovery")
	}
	s.snapshotToken = token
	return storedBefore, nil
}

func (s *adminOrphanScanner) listPhysicalOrphans(ctx context.Context, emit func(string, []adminOrphanObject) error) error {
	cursor := ""
	for {
		var keys []string
		var sizes []int64
		err := s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, fmt.Sprintf(`select key,size from %s
				where not is_marker and snapshot_token=$3 and key > $1
				order by key collate "C" limit $2`, s.tableSQL), cursor, adminOrphanPageSize, s.snapshotToken)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var key string
				var size int64
				if err := rows.Scan(&key, &size); err != nil {
					return err
				}
				keys = append(keys, key)
				sizes = append(sizes, size)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		if len(keys) == 0 {
			return nil
		}
		names := make([]string, len(keys))
		versions := make([]string, len(keys))
		for index, key := range keys {
			names[index], versions[index] = s.splitPhysicalKey(key)
		}
		present := map[string]struct{}{}
		err = s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `select name,coalesce(version,'') from storage.objects
				where bucket_id=$1 and (name,coalesce(version,'')) in
				(select * from unnest($2::text[],$3::text[]))`, s.bucket, names, versions)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var name, version string
				if err := rows.Scan(&name, &version); err != nil {
					return err
				}
				present[s.physicalKey(name, version)] = struct{}{}
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		orphans := make([]adminOrphanObject, 0, len(keys))
		for index, key := range keys {
			if _, ok := present[key]; ok {
				continue
			}
			orphans = append(orphans, adminOrphanObject{Name: names[index], Version: versions[index], Size: sizes[index]})
		}
		if len(orphans) > 0 {
			if err := emit("s3Orphans", orphans); err != nil {
				return err
			}
		}
		if len(keys) < adminOrphanPageSize {
			return nil
		}
		cursor = keys[len(keys)-1]
	}
}

func (s *adminOrphanScanner) listDBOrphans(ctx context.Context, before time.Time, emit func(string, []adminOrphanObject) error) error {
	lastName, lastVersion := "", ""
	for {
		objects := make([]adminOrphanObject, 0, adminOrphanPageSize)
		err := s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `select name,coalesce(version,''),metadata from storage.objects
				where bucket_id=$1 and created_at < $2
				and (name collate "C",coalesce(version,'') collate "C") > ($3::text collate "C",$4::text collate "C")
				order by name collate "C",coalesce(version,'') collate "C" limit $5`,
				s.bucket, before, lastName, lastVersion, adminOrphanPageSize)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var object adminOrphanObject
				var metadata []byte
				if err := rows.Scan(&object.Name, &object.Version, &metadata); err != nil {
					return err
				}
				object.Size = adminOrphanMetadataSize(metadata)
				objects = append(objects, object)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		if len(objects) == 0 {
			return nil
		}
		keys := make([]string, len(objects))
		for index, object := range objects {
			keys[index] = s.physicalKey(object.Name, object.Version)
		}
		present := map[string]struct{}{}
		err = s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, fmt.Sprintf(`select key from %s
				where not is_marker and snapshot_token=$2 and key=any($1::text[])`, s.tableSQL), keys, s.snapshotToken)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var key string
				if err := rows.Scan(&key); err != nil {
					return err
				}
				present[key] = struct{}{}
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		orphans := make([]adminOrphanObject, 0, len(objects))
		for index, object := range objects {
			if _, ok := present[keys[index]]; !ok {
				orphans = append(orphans, object)
			}
		}
		if len(orphans) > 0 {
			if err := emit("dbOrphans", orphans); err != nil {
				return err
			}
		}
		if len(objects) < adminOrphanPageSize {
			return nil
		}
		lastName = objects[len(objects)-1].Name
		lastVersion = objects[len(objects)-1].Version
	}
}

func adminOrphanMetadataSize(raw []byte) int64 {
	var metadata map[string]any
	if json.Unmarshal(raw, &metadata) != nil {
		return 0
	}
	for _, key := range []string{"size", "contentLength"} {
		if value, ok := metadata[key].(float64); ok {
			return int64(value)
		}
	}
	return 0
}

func (s *adminOrphanScanner) deleteDBOrphans(ctx context.Context, before time.Time, emit func(string, []adminOrphanObject) error) error {
	return s.listDBOrphans(ctx, before, func(_ string, objects []adminOrphanObject) error {
		names := make([]string, len(objects))
		versions := make([]string, len(objects))
		for index, object := range objects {
			names[index], versions[index] = object.Name, object.Version
		}
		deleted := make([]adminOrphanObject, 0, len(objects))
		err := s.db.Super(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `delete from storage.objects o
				where o.bucket_id=$1 and o.created_at < $2 and exists (
					select 1 from unnest($3::text[],$4::text[]) p(name,version)
					where p.name=o.name and p.version=coalesce(o.version,'')
				) returning o.name,coalesce(o.version,''),o.metadata`, s.bucket, before, names, versions)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var object adminOrphanObject
				var metadata []byte
				if err := rows.Scan(&object.Name, &object.Version, &metadata); err != nil {
					return err
				}
				object.Size = adminOrphanMetadataSize(metadata)
				deleted = append(deleted, object)
			}
			return rows.Err()
		})
		if err != nil {
			return err
		}
		if len(deleted) == 0 {
			return nil
		}
		return emit("dbOrphans", deleted)
	})
}

func (s *adminOrphanScanner) deletePhysicalOrphans(ctx context.Context, emit func(string, []adminOrphanObject) error) error {
	return s.listPhysicalOrphans(ctx, func(_ string, objects []adminOrphanObject) error {
		deleted := make([]adminOrphanObject, 0, len(objects))
		for _, object := range objects {
			// Recheck immediately before deletion. Exact versions are immutable;
			// this closes the ordinary scan/upload race while the cutoff excludes
			// uploads whose metadata commit may still be in flight.
			var exists bool
			err := s.db.Super(ctx, func(tx pgx.Tx) error {
				return tx.QueryRow(ctx, `select exists(select 1 from storage.objects
					where bucket_id=$1 and name=$2 and coalesce(version,'')=$3)`,
					s.bucket, object.Name, object.Version).Scan(&exists)
			})
			if err != nil {
				return err
			}
			if exists {
				continue
			}
			if s.backup == nil {
				return errors.New("backup queue is not configured")
			}
			if err := s.backup.EnqueueBackupObject(ctx, s.tenant, s.bucket, object.Name, object.Version, object.Size, true); err != nil {
				return err
			}
			deleted = append(deleted, object)
		}
		if len(deleted) == 0 {
			return nil
		}
		return emit("s3Orphans", deleted)
	})
}
