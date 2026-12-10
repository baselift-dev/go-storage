package database

import (
	"context"
	"fmt"
	"strings"
)

// verifyBootstrapInvariants rejects a current-looking database whose managed
// schema was damaged after the migration marker was published. The migration
// source fingerprint is deliberately broader than this check (and includes
// user-managed RLS policies), so it cannot be compared byte-for-byte during
// normal startup. These invariants cover the relations, critical column types,
// control-plane constraints, operational indexes, RLS gates, notification
// triggers, and pg-boss version that this binary actually depends on while
// leaving application policies free to change independently.
func (p *Pool) verifyBootstrapInvariants(ctx context.Context) error {
	if p == nil || p.pool == nil {
		return fmt.Errorf("verify storage bootstrap invariants: PostgreSQL pool is not configured")
	}
	queueShapeCurrent, err := p.queueV25ShapeCurrent(ctx, false)
	if err != nil {
		return fmt.Errorf("verify storage bootstrap invariants: %w", err)
	}
	if !queueShapeCurrent {
		return fmt.Errorf("storage schema is not current: managed schema invariant failed (pgboss_v10 core shape or routine definition is incompatible); run storage-migrate in an isolated repair job")
	}
	if err := verifyQueueSchemaSafety(ctx, p.pool); err != nil {
		return fmt.Errorf("storage schema is not current: managed schema invariant failed (%w); run storage-migrate in an isolated repair job", err)
	}
	rows, err := p.pool.Query(ctx, bootstrapInvariantQuery, CurrentBootstrapVersion)
	if err != nil {
		return fmt.Errorf("verify storage bootstrap invariants: %w", err)
	}
	defer rows.Close()
	issues := make([]string, 0, 8)
	for rows.Next() {
		var issue string
		if err := rows.Scan(&issue); err != nil {
			return fmt.Errorf("verify storage bootstrap invariants: %w", err)
		}
		issues = append(issues, issue)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("verify storage bootstrap invariants: %w", err)
	}
	if len(issues) != 0 {
		return fmt.Errorf("storage schema is not current: managed schema invariant failed (%s); run storage-migrate in an isolated repair job", strings.Join(issues, "; "))
	}
	return nil
}

// Keep this query read-only and bounded. It returns at most eight deterministic
// diagnostics so startup cannot be made noisy by a badly damaged catalog.
const bootstrapInvariantQuery = `
with
required_relations(schema_name,relation_name,relkind) as (values
  ('storage','buckets','r'),
  ('storage','objects','r'),
  ('storage','tus_uploads','r'),
  ('storage','tus_upload_chunks','r'),
  ('storage','s3_multipart_uploads','r'),
  ('storage','s3_multipart_uploads_parts','r'),
  ('storage','s3_multipart_upload_leases','r'),
	  ('storage','buckets_vectors','r'),
	  ('storage','vector_indexes','r'),
	  ('storage','vector_physical_database_bindings','r'),
	  ('storage','vector_index_deletions','r'),
	  ('storage','vectors','r'),
  ('storage','buckets_analytics','r'),
  ('storage','iceberg_namespaces','r'),
  ('storage','iceberg_tables','r'),
  ('storage','admin_tenants','r'),
  ('storage','admin_s3_credentials','r'),
  ('storage','admin_jwks','r'),
  ('storage','admin_tenant_migrations','r'),
  ('storage','admin_metrics_config','r'),
  ('storage','go_storage_database_identity','r'),
  ('storage','go_storage_migration_history','r'),
  ('storage','s3_orphan_scan_snapshots','r'),
  ('public','tenants','r'),
  ('public','tenants_s3_credentials','r'),
  ('public','tenants_jwks','r'),
  ('public','iceberg_catalogs','r'),
  ('public','iceberg_namespaces','r'),
  ('public','iceberg_tables','r'),
  ('public','shard','r'),
  ('public','shard_slots','r'),
  ('public','shard_reservation','r'),
  ('public','event_upgrades','r'),
  ('pgboss_v10','version','r'),
  ('pgboss_v10','queue','r'),
  ('pgboss_v10','job','p'),
  ('pgboss_v10','archive','r'),
  ('pgboss_v10','go_storage_queue_identity','r')
),
required_columns(schema_name,relation_name,column_name,type_name,not_null) as (values
  ('storage','buckets','id','text',true),
  ('storage','buckets','name','text',true),
  ('storage','buckets','file_size_limit','bigint',false),
  ('storage','buckets','allowed_mime_types','text[]',false),
  ('storage','buckets','owner_id','text',false),
  ('storage','buckets','type','storage.buckettype',true),
  ('storage','objects','id','uuid',true),
  ('storage','objects','bucket_id','text',true),
  ('storage','objects','name','text',true),
  ('storage','objects','metadata','jsonb',true),
  ('storage','objects','version','text',true),
  ('storage','objects','owner_id','text',false),
  ('storage','objects','user_metadata','jsonb',false),
  ('storage','tus_uploads','id','uuid',true),
  ('storage','tus_uploads','bucket_id','text',true),
  ('storage','tus_uploads','object_name','text',true),
  ('storage','tus_uploads','upload_length','bigint',true),
  ('storage','tus_uploads','upload_offset','bigint',true),
  ('storage','tus_uploads','version','text',true),
  ('storage','tus_uploads','terminating_at','timestamp with time zone',false),
  ('storage','tus_uploads','expires_at','timestamp with time zone',true),
  ('storage','tus_upload_chunks','upload_id','uuid',true),
  ('storage','tus_upload_chunks','chunk_offset','bigint',true),
  ('storage','tus_upload_chunks','object_key','text',true),
  ('storage','s3_multipart_uploads','id','text',true),
  ('storage','s3_multipart_uploads','in_progress_size','bigint',true),
  ('storage','s3_multipart_uploads','upload_signature','text',true),
  ('storage','s3_multipart_uploads','bucket_id','text',true),
  ('storage','s3_multipart_uploads','key','text',true),
  ('storage','s3_multipart_uploads','version','text',true),
  ('storage','s3_multipart_uploads','metadata','jsonb',false),
  ('storage','s3_multipart_uploads_parts','upload_id','text',true),
  ('storage','s3_multipart_uploads_parts','size','bigint',true),
  ('storage','s3_multipart_uploads_parts','part_number','integer',true),
  ('storage','s3_multipart_uploads_parts','etag','text',true),
  ('storage','s3_multipart_upload_leases','upload_id','text',true),
  ('storage','s3_multipart_upload_leases','part_number','integer',true),
  ('storage','s3_multipart_upload_leases','token','uuid',true),
  ('storage','s3_multipart_upload_leases','kind','text',true),
  ('storage','s3_multipart_upload_leases','expires_at','timestamp with time zone',true),
	('storage','buckets_vectors','id','text',true),
	('storage','buckets_vectors','type','storage.buckettype',true),
	('storage','buckets_vectors','created_at','timestamp with time zone',true),
	('storage','buckets_vectors','updated_at','timestamp with time zone',true),
	('storage','vector_indexes','id','text',true),
	('storage','vector_indexes','bucket_id','text',true),
  ('storage','vector_indexes','name','text',true),
	('storage','vector_indexes','data_type','text',true),
  ('storage','vector_indexes','dimension','integer',true),
  ('storage','vector_indexes','distance_metric','text',true),
	('storage','vector_indexes','metadata_configuration','jsonb',false),
		('storage','vector_indexes','created_at','timestamp with time zone',true),
		('storage','vector_indexes','updated_at','timestamp with time zone',true),
	  ('storage','vector_physical_database_bindings','tenant_id','text',true),
	  ('storage','vector_physical_database_bindings','physical_database_id','uuid',true),
	  ('storage','vector_physical_database_bindings','physical_database_name','text',true),
	  ('storage','vector_physical_database_bindings','created_at','timestamp with time zone',true),
	  ('storage','vector_physical_database_bindings','updated_at','timestamp with time zone',true),
	  ('storage','vector_index_deletions','tenant_id','text',true),
	  ('storage','vector_index_deletions','bucket_id','text',true),
	  ('storage','vector_index_deletions','index_name','text',true),
	  ('storage','vector_index_deletions','index_id','text',true),
	  ('storage','vector_index_deletions','physical_table_name','text',true),
	  ('storage','vector_index_deletions','physical_database_id','uuid',true),
	  ('storage','vector_index_deletions','physical_database_name','text',true),
	  ('storage','vector_index_deletions','physical_relation_oid','bigint',false),
	  ('storage','vector_index_deletions','created_at','timestamp with time zone',true),
	  ('storage','vector_index_deletions','updated_at','timestamp with time zone',true),
  ('storage','vectors','bucket_name','text',true),
  ('storage','vectors','index_name','text',true),
  ('storage','vectors','key','text',true),
  ('storage','vectors','data','jsonb',true),
  ('storage','vectors','metadata','jsonb',true),
  ('storage','buckets_analytics','id','uuid',true),
  ('storage','buckets_analytics','name','text',true),
  ('storage','buckets_analytics','type','storage.buckettype',true),
  ('storage','iceberg_namespaces','catalog_id','uuid',true),
  ('storage','iceberg_namespaces','name','text',true),
  ('storage','iceberg_namespaces','metadata','jsonb',true),
  ('storage','iceberg_tables','namespace_id','uuid',true),
  ('storage','iceberg_tables','catalog_id','uuid',true),
  ('storage','iceberg_tables','name','text',true),
  ('storage','iceberg_tables','location','text',true),
  ('storage','iceberg_tables','metadata_cache','jsonb',true),
  ('storage','admin_tenants','id','text',true),
  ('storage','admin_tenants','config','jsonb',true),
  ('storage','admin_s3_credentials','id','uuid',true),
  ('storage','admin_s3_credentials','tenant_id','text',true),
  ('storage','admin_s3_credentials','access_key','text',true),
  ('storage','admin_s3_credentials','secret_key','text',true),
  ('storage','admin_s3_credentials','description','text',true),
  ('storage','admin_s3_credentials','claims','jsonb',true),
  ('storage','admin_s3_credentials','created_at','timestamp with time zone',true),
  ('storage','admin_jwks','kid','text',true),
  ('storage','admin_jwks','tenant_id','text',true),
  ('storage','admin_jwks','kind','text',true),
  ('storage','admin_jwks','jwk','jsonb',true),
  ('storage','admin_jwks','active','boolean',true),
  ('storage','admin_jwks','created_at','timestamp with time zone',true),
  ('storage','admin_tenant_migrations','tenant_id','text',true),
  ('storage','admin_tenant_migrations','version','text',true),
  ('storage','admin_tenant_migrations','status','text',true),
  ('storage','admin_metrics_config','name','text',true),
  ('storage','admin_metrics_config','enabled','boolean',true),
  ('storage','go_storage_database_identity','singleton','boolean',true),
  ('storage','go_storage_database_identity','id','uuid',true),
  ('storage','go_storage_migration_history','source_kind','text',true),
  ('storage','go_storage_migration_history','source_fingerprint','text',true),
  ('storage','go_storage_migration_history','target_version','text',true),
  ('storage','go_storage_migration_history','binary_rollback_safe','boolean',true),
  ('storage','go_storage_migration_history','status','text',true),
  ('storage','s3_orphan_scan_snapshots','table_name','text',true),
  ('storage','s3_orphan_scan_snapshots','snapshot_token','uuid',true),
  ('storage','s3_orphan_scan_snapshots','expected_rows','bigint',false),
  ('public','tenants','id','text',true),
  ('public','tenants','anon_key','text',true),
  ('public','tenants','database_url','text',true),
  ('public','tenants','database_pool_url','text',false),
  ('public','tenants','max_connections','integer',false),
  ('public','tenants','jwt_secret','text',true),
  ('public','tenants','jwks','jsonb',false),
  ('public','tenants','service_key','text',true),
  ('public','tenants','file_size_limit','bigint',true),
  ('public','tenants','feature_image_transformation','boolean',true),
  ('public','tenants','image_transformation_max_resolution','integer',false),
  ('public','tenants','feature_purge_cache','boolean',true),
  ('public','tenants','migrations_version','text',false),
  ('public','tenants','migrations_status','text',false),
  ('public','tenants','migrations_target_version','text',true),
  ('public','tenants','feature_s3_protocol','boolean',true),
  ('public','tenants','feature_iceberg_catalog','boolean',true),
  ('public','tenants','feature_iceberg_catalog_max_namespaces','integer',true),
  ('public','tenants','feature_iceberg_catalog_max_tables','integer',true),
  ('public','tenants','feature_iceberg_catalog_max_catalogs','integer',true),
  ('public','tenants','feature_vector_buckets','boolean',true),
  ('public','tenants','feature_vector_buckets_max_buckets','integer',true),
  ('public','tenants','feature_vector_buckets_max_indexes','integer',true),
  ('public','tenants','delete_objects_limit','integer',false),
  ('public','tenants','tracing_mode','text',true),
  ('public','tenants','disable_events','text[]',false),
  ('public','tenants','database_pool_mode','text',false),
  ('public','tenants','created_at','timestamp without time zone',false),
  ('public','tenants','cursor_id','integer',true),
  ('public','tenants_s3_credentials','id','uuid',true),
  ('public','tenants_s3_credentials','description','text',true),
  ('public','tenants_s3_credentials','tenant_id','text',false),
  ('public','tenants_s3_credentials','access_key','text',true),
  ('public','tenants_s3_credentials','secret_key','text',true),
  ('public','tenants_s3_credentials','created_at','timestamp with time zone',true),
  ('public','tenants_s3_credentials','claims','json',true),
  ('public','tenants_jwks','id','uuid',true),
  ('public','tenants_jwks','tenant_id','text',false),
  ('public','tenants_jwks','kind','character varying(50)',true),
  ('public','tenants_jwks','content','text',true),
  ('public','tenants_jwks','active','boolean',true),
  ('public','tenants_jwks','created_at','timestamp with time zone',true),
  ('public','iceberg_catalogs','id','uuid',true),
  ('public','iceberg_catalogs','tenant_id','text',true),
  ('public','iceberg_catalogs','name','text',true),
  ('public','iceberg_namespaces','tenant_id','text',true),
  ('public','iceberg_namespaces','catalog_id','uuid',true),
  ('public','iceberg_namespaces','metadata','jsonb',true),
  ('public','iceberg_tables','tenant_id','text',true),
  ('public','iceberg_tables','namespace_id','uuid',true),
  ('public','iceberg_tables','catalog_id','uuid',true),
  ('public','iceberg_tables','location','text',true),
  ('public','iceberg_tables','metadata_cache','jsonb',true),
  ('public','shard','id','bigint',true),
  ('public','shard','kind','text',true),
  ('public','shard','shard_key','text',true),
  ('public','shard','capacity','integer',true),
  ('public','shard','next_slot','integer',true),
  ('public','shard','status','text',true),
  ('public','shard_slots','shard_id','bigint',true),
  ('public','shard_slots','slot_no','integer',true),
  ('public','shard_slots','tenant_id','text',false),
  ('public','shard_slots','resource_id','text',false),
  ('public','shard_reservation','id','uuid',true),
  ('public','shard_reservation','kind','text',true),
  ('public','shard_reservation','resource_id','text',true),
  ('public','shard_reservation','shard_id','bigint',true),
  ('public','shard_reservation','slot_no','integer',true),
  ('public','shard_reservation','status','text',true),
  ('public','shard_reservation','lease_expires_at','timestamp with time zone',true),
  ('public','event_upgrades','id','integer',true),
  ('public','event_upgrades','event_id','text',true),
  ('pgboss_v10','version','version','integer',true),
  ('pgboss_v10','queue','name','text',true),
  ('pgboss_v10','queue','partition_name','text',false),
  ('pgboss_v10','job','id','uuid',true),
  ('pgboss_v10','job','name','text',true),
  ('pgboss_v10','job','data','jsonb',false),
  ('pgboss_v10','job','state','pgboss_v10.job_state',true),
  ('pgboss_v10','job','retry_limit','integer',true),
  ('pgboss_v10','job','start_after','timestamp with time zone',true),
  ('pgboss_v10','job','output','jsonb',false),
  ('pgboss_v10','archive','id','uuid',true),
  ('pgboss_v10','archive','state','pgboss_v10.job_state',true),
  ('pgboss_v10','go_storage_queue_identity','singleton','boolean',true),
  ('pgboss_v10','go_storage_queue_identity','version','text',true)
),
required_routines(signature,volatility,language_name,result_type,source_digest,application_execute) as (values
  ('storage.extension(text)','i','plpgsql','text','33e24b099cb070d371cf8019e631d035',true),
  ('storage.foldername(text)','i','plpgsql','text[]','e6cfcd70f6d4437a58708ee8e5c41f1a',true),
  ('storage.filename(text)','i','plpgsql','text','087f2b85177106f844e6cd36623c05df',true),
  ('storage.get_size_by_bucket()','s','plpgsql','TABLE(size bigint, bucket_id text)','1d856279b505994ce24dddc8a9c4a510',true),
  ('storage.can_insert_object(text,text,uuid,jsonb)','v','plpgsql','void','025e817610f1b65cc180d5df6b024356',true),
  ('storage.operation()','s','plpgsql','text','3a7eca4f8b403de8009463b35769ed07',true),
  ('storage.allow_only_operation(text)','s','sql','boolean','3619f63aadaeac50a1121075b0e4d3ee',true),
  ('storage.allow_any_operation(text[])','s','sql','boolean','e518f86f8dc90c9d11703d5ff07f9ee3',true),
  ('public.tenants_migration_generation_fence_trigger()','v','plpgsql','trigger','7fa562e12c90266fb19c78bcbc584e8a',false)
),
required_roles(role_name,bypass_rls) as (values
  ('anon',false),
  ('authenticated',false),
  ('service_role',true)
),
restricted_relations(schema_name,relation_name) as (values
  ('storage','admin_tenants'),
  ('storage','admin_s3_credentials'),
  ('storage','admin_jwks'),
  ('storage','admin_tenant_migrations'),
  ('storage','admin_metrics_config'),
  ('storage','go_storage_database_identity'),
	  ('storage','go_storage_migration_history'),
	  ('storage','s3_orphan_scan_snapshots'),
	  ('storage','vector_physical_database_bindings'),
	  ('storage','vector_index_deletions'),
  ('public','tenants'),
  ('public','tenants_cursor_id_seq'),
  ('public','tenants_s3_credentials'),
  ('public','tenants_jwks'),
  ('public','iceberg_catalogs'),
  ('public','iceberg_namespaces'),
  ('public','iceberg_tables'),
  ('public','shard'),
  ('public','shard_id_seq'),
  ('public','shard_slots'),
  ('public','shard_reservation'),
	  ('public','event_upgrades'),
	  ('public','event_upgrades_id_seq'),
	  ('public','go_legacy_event_upgrades')
),
restricted_routines(signature) as (values
  ('storage.admin_metrics_config_notify_trigger()'),
  ('public.tenants_migration_generation_fence_trigger()'),
  ('public.tenants_update_notify_trigger()'),
  ('public.tenants_delete_notify_trigger()'),
  ('public.tenants_s3_credentials_update_notify_trigger()'),
  ('public.tenants_s3_credentials_delete_notify_trigger()'),
  ('public.tenants_jwks_update_notify_trigger()'),
  ('public.tenants_jwks_delete_notify_trigger()')
),
required_constraints(schema_name,relation_name,constraint_name,definition) as (values
  ('storage','objects','objects_bucket_id_fkey','FOREIGN KEY (bucket_id) REFERENCES storage.buckets(id)'),
  ('storage','objects','objects_bucket_id_name_key','UNIQUE (bucket_id, name)'),
  ('storage','tus_upload_chunks','tus_upload_chunks_upload_id_fkey','FOREIGN KEY (upload_id) REFERENCES storage.tus_uploads(id) ON DELETE CASCADE'),
  ('storage','s3_multipart_uploads_parts','s3_multipart_uploads_parts_upload_id_fkey','FOREIGN KEY (upload_id) REFERENCES storage.s3_multipart_uploads(id) ON DELETE CASCADE'),
  ('storage','s3_multipart_uploads_parts','s3_multipart_uploads_parts_upload_id_part_number_key','UNIQUE (upload_id, part_number)'),
  ('storage','s3_multipart_upload_leases','s3_multipart_upload_leases_upload_id_fkey','FOREIGN KEY (upload_id) REFERENCES storage.s3_multipart_uploads(id) ON DELETE CASCADE'),
	('storage','vector_indexes','vector_indexes_bucket_id_fkey','FOREIGN KEY (bucket_id) REFERENCES storage.buckets_vectors(id)'),
	('storage','vector_physical_database_bindings','vector_physical_database_bindings_pkey','PRIMARY KEY (tenant_id)'),
	('storage','vector_index_deletions','vector_index_deletions_physical_relation_oid_check','CHECK (physical_relation_oid IS NULL OR physical_relation_oid > 0)'),
	('storage','vector_index_deletions','vector_index_deletions_pkey','PRIMARY KEY (tenant_id, bucket_id, index_name)'),
	('storage','vectors','vectors_bucket_name_index_name_fkey','FOREIGN KEY (bucket_name, index_name) REFERENCES storage.vector_indexes(bucket_id, name) ON DELETE CASCADE'),
  ('storage','admin_tenant_migrations','admin_tenant_migrations_tenant_id_fkey','FOREIGN KEY (tenant_id) REFERENCES storage.admin_tenants(id) ON DELETE CASCADE'),
  ('public','tenants_s3_credentials','tenants_s3_credentials_tenant_id_fkey','FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE'),
  ('public','tenants_jwks','tenants_jwks_tenant_id_fkey','FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE'),
  ('public','iceberg_namespaces','iceberg_namespaces_catalog_id_fkey','FOREIGN KEY (catalog_id) REFERENCES iceberg_catalogs(id) ON UPDATE CASCADE ON DELETE CASCADE'),
  ('public','iceberg_tables','iceberg_tables_catalog_id_fkey','FOREIGN KEY (catalog_id) REFERENCES iceberg_catalogs(id) ON UPDATE CASCADE ON DELETE CASCADE'),
  ('public','iceberg_tables','iceberg_tables_namespace_id_fkey','FOREIGN KEY (namespace_id) REFERENCES iceberg_namespaces(id) ON DELETE RESTRICT'),
  ('public','shard_slots','shard_slots_shard_id_fkey','FOREIGN KEY (shard_id) REFERENCES shard(id) ON DELETE CASCADE'),
  ('public','shard_reservation','shard_reservation_shard_id_slot_no_fkey','FOREIGN KEY (shard_id, slot_no) REFERENCES shard_slots(shard_id, slot_no) ON DELETE RESTRICT')
),
required_indexes(schema_name,index_name,definition) as (values
  ('storage','idx_objects_bucket_id_name','CREATE INDEX idx_objects_bucket_id_name ON storage.objects USING btree (bucket_id, name COLLATE "C")'),
  ('storage','idx_tus_uploads_expires_at_id','CREATE INDEX idx_tus_uploads_expires_at_id ON storage.tus_uploads USING btree (expires_at, id)'),
  ('storage','idx_multipart_uploads_list','CREATE INDEX idx_multipart_uploads_list ON storage.s3_multipart_uploads USING btree (bucket_id, key, created_at)'),
  ('storage','idx_multipart_parts_upload_number','CREATE INDEX idx_multipart_parts_upload_number ON storage.s3_multipart_uploads_parts USING btree (upload_id, part_number)'),
	('storage','vector_indexes_name_bucket_id_idx','CREATE UNIQUE INDEX vector_indexes_name_bucket_id_idx ON storage.vector_indexes USING btree (name, bucket_id)'),
  ('public','tenants_migration_version_idx','CREATE INDEX tenants_migration_version_idx ON public.tenants USING btree (cursor_id, migrations_version, migrations_status)'),
  ('public','tenants_s3_credentials_access_key_idx','CREATE UNIQUE INDEX tenants_s3_credentials_access_key_idx ON public.tenants_s3_credentials USING btree (tenant_id, access_key)'),
  ('public','tenants_jwks_unique_active_signing_key_idx','CREATE UNIQUE INDEX tenants_jwks_unique_active_signing_key_idx ON public.tenants_jwks USING btree (tenant_id) WHERE ((active = true) AND ((kind)::text = ''storage-url-signing-key''::text))'),
  ('public','iceberg_catalogs_name_deleted_at_idx','CREATE UNIQUE INDEX iceberg_catalogs_name_deleted_at_idx ON public.iceberg_catalogs USING btree (tenant_id, name) WHERE (deleted_at IS NULL)'),
  ('public','shard_slots_free_idx','CREATE INDEX shard_slots_free_idx ON public.shard_slots USING btree (shard_id, slot_no) WHERE (resource_id IS NULL)'),
  ('public','shard_reservation_active_slot_idx','CREATE INDEX shard_reservation_active_slot_idx ON public.shard_reservation USING btree (shard_id, slot_no, lease_expires_at) WHERE (status = ''pending''::text)'),
  ('public','shard_reservation_kind_resource_confirmed_idx','CREATE UNIQUE INDEX shard_reservation_kind_resource_confirmed_idx ON public.shard_reservation USING btree (tenant_id, kind, resource_id)')
),
required_rls(schema_name,relation_name) as (values
  ('storage','buckets'),
  ('storage','objects'),
  ('storage','tus_uploads'),
  ('storage','tus_upload_chunks'),
  ('storage','s3_multipart_uploads'),
  ('storage','s3_multipart_uploads_parts'),
  ('storage','s3_multipart_upload_leases'),
	('storage','buckets_vectors'),
		('storage','vector_indexes'),
	  ('storage','vector_physical_database_bindings'),
	  ('storage','vector_index_deletions'),
  ('storage','buckets_analytics'),
  ('storage','iceberg_namespaces'),
  ('storage','iceberg_tables')
),
required_triggers(schema_name,relation_name,trigger_name,definition) as (values
  ('storage','admin_metrics_config','admin_metrics_config_notify_trigger','CREATE TRIGGER admin_metrics_config_notify_trigger AFTER INSERT OR DELETE OR UPDATE ON storage.admin_metrics_config FOR EACH STATEMENT EXECUTE FUNCTION storage.admin_metrics_config_notify_trigger()'),
  ('public','tenants','tenants_migration_generation_fence_trigger','CREATE TRIGGER tenants_migration_generation_fence_trigger BEFORE INSERT OR UPDATE ON tenants FOR EACH ROW EXECUTE FUNCTION tenants_migration_generation_fence_trigger('''||$1||''')'),
  ('public','tenants','tenants_update_notify_trigger','CREATE TRIGGER tenants_update_notify_trigger AFTER UPDATE ON tenants FOR EACH ROW EXECUTE FUNCTION tenants_update_notify_trigger()'),
  ('public','tenants','tenants_delete_notify_trigger','CREATE TRIGGER tenants_delete_notify_trigger AFTER DELETE ON tenants FOR EACH ROW EXECUTE FUNCTION tenants_delete_notify_trigger()'),
  ('public','tenants_s3_credentials','tenants_s3_credentials_update_notify_trigger','CREATE TRIGGER tenants_s3_credentials_update_notify_trigger AFTER UPDATE ON tenants_s3_credentials FOR EACH ROW EXECUTE FUNCTION tenants_s3_credentials_update_notify_trigger()'),
  ('public','tenants_s3_credentials','tenants_s3_credentials_delete_notify_trigger','CREATE TRIGGER tenants_s3_credentials_delete_notify_trigger AFTER DELETE ON tenants_s3_credentials FOR EACH ROW EXECUTE FUNCTION tenants_s3_credentials_delete_notify_trigger()'),
  ('public','tenants_jwks','tenants_jwks_insert_notify_trigger','CREATE TRIGGER tenants_jwks_insert_notify_trigger AFTER INSERT ON tenants_jwks FOR EACH ROW EXECUTE FUNCTION tenants_jwks_update_notify_trigger()'),
  ('public','tenants_jwks','tenants_jwks_update_notify_trigger','CREATE TRIGGER tenants_jwks_update_notify_trigger AFTER UPDATE ON tenants_jwks FOR EACH ROW EXECUTE FUNCTION tenants_jwks_update_notify_trigger()'),
  ('public','tenants_jwks','tenants_jwks_delete_notify_trigger','CREATE TRIGGER tenants_jwks_delete_notify_trigger AFTER DELETE ON tenants_jwks FOR EACH ROW EXECUTE FUNCTION tenants_jwks_delete_notify_trigger()')
),
issues as (
  select 'relation '||r.schema_name||'.'||r.relation_name||' missing or wrong kind' as issue
  from required_relations r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
  where c.oid is null or c.relkind::text<>r.relkind
  union all
  select 'column '||r.schema_name||'.'||r.relation_name||'.'||r.column_name||' missing or incompatible'
  from required_columns r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
  left join pg_attribute a on a.attrelid=c.oid and a.attname=r.column_name and a.attnum>0 and not a.attisdropped
  where a.attnum is null or format_type(a.atttypid,a.atttypmod)<>r.type_name or a.attnotnull<>r.not_null
  union all
  select 'storage native Vector metadata column set is incompatible'
  where to_regclass('storage.vector_buckets') is not null or
    coalesce((select array_agg(a.attname order by a.attname)
      from pg_attribute a where a.attrelid=to_regclass('storage.buckets_vectors')
        and a.attnum>0 and not a.attisdropped),array[]::name[])<>
      array['created_at','id','type','updated_at']::name[] or
    coalesce((select array_agg(a.attname order by a.attname)
      from pg_attribute a where a.attrelid=to_regclass('storage.vector_indexes')
        and a.attnum>0 and not a.attisdropped),array[]::name[])<>
      array['bucket_id','created_at','data_type','dimension','distance_metric','id','metadata_configuration','name','updated_at']::name[]
  union all
  select 'storage vector physical database binding column set is incompatible'
  where coalesce((select array_agg(a.attname order by a.attname)
    from pg_attribute a where a.attrelid=to_regclass('storage.vector_physical_database_bindings')
      and a.attnum>0 and not a.attisdropped),array[]::name[])<>
    array['created_at','physical_database_id','physical_database_name','tenant_id','updated_at']::name[]
  union all
  select 'storage vector deletion saga column set is incompatible'
  where coalesce((select array_agg(a.attname order by a.attname)
    from pg_attribute a where a.attrelid=to_regclass('storage.vector_index_deletions')
      and a.attnum>0 and not a.attisdropped),array[]::name[])<>
    array['bucket_id','created_at','index_id','index_name','physical_database_id','physical_database_name','physical_relation_oid','physical_table_name','tenant_id','updated_at']::name[]
  union all
  select 'constraint '||r.schema_name||'.'||r.relation_name||'.'||r.constraint_name||' missing or invalid'
  from required_constraints r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
  left join pg_constraint x on x.conrelid=c.oid and x.conname=r.constraint_name
  where x.oid is null or not x.convalidated or pg_get_constraintdef(x.oid,true)<>r.definition
  union all
  select 'index '||r.schema_name||'.'||r.index_name||' missing or invalid'
  from required_indexes r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.index_name
  left join pg_index x on x.indexrelid=c.oid
  where x.indexrelid is null or not x.indisvalid or not x.indisready or (
    pg_get_indexdef(c.oid)<>r.definition and not (
      r.schema_name='storage' and r.index_name='idx_multipart_uploads_list' and
      pg_get_indexdef(c.oid)='CREATE INDEX idx_multipart_uploads_list ON storage.s3_multipart_uploads USING btree (bucket_id, key COLLATE "C", created_at)'
    )
  )
  union all
  select 'RLS disabled on '||r.schema_name||'.'||r.relation_name
  from required_rls r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
  where c.oid is null or not c.relrowsecurity
  union all
  select 'trigger '||r.schema_name||'.'||r.relation_name||'.'||r.trigger_name||' missing or disabled'
  from required_triggers r
  left join pg_namespace n on n.nspname=r.schema_name
  left join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
  left join pg_trigger t on t.tgrelid=c.oid and t.tgname=r.trigger_name and not t.tgisinternal
  where t.oid is null or t.tgenabled not in ('O','A') or pg_get_triggerdef(t.oid,true)<>r.definition
  union all
  select 'tenant migration generation targets do not match current bootstrap version'
  where exists(
    select 1 from public.tenants
    where migrations_target_version is distinct from $1
  )
  union all
  select 'routine '||r.signature||' missing or incompatible'
  from required_routines r
  left join pg_proc p on p.oid=to_regprocedure(r.signature)
  left join pg_language l on l.oid=p.prolang
  where p.oid is null or p.prokind<>'f' or p.provolatile::text<>r.volatility or p.prosecdef
     or l.lanname<>r.language_name or pg_get_function_result(p.oid)<>r.result_type
     or md5(regexp_replace(btrim(p.prosrc), E'\\s+', ' ', 'g'))<>r.source_digest
     or coalesce(has_function_privilege('anon',p.oid,'EXECUTE'),false)<>r.application_execute
     or coalesce(has_function_privilege('authenticated',p.oid,'EXECUTE'),false)<>r.application_execute
     or coalesce(has_function_privilege('service_role',p.oid,'EXECUTE'),false)<>r.application_execute
  union all
  select 'role '||r.role_name||' missing or unsafe'
  from required_roles r
  left join pg_roles p on p.rolname=r.role_name
  where p.oid is null or p.rolcanlogin or p.rolsuper or p.rolinherit or
	      p.rolcreatedb or p.rolcreaterole or p.rolreplication or p.rolbypassrls<>r.bypass_rls or
	      exists(select 1 from pg_auth_members m where m.member=p.oid)
  union all
  select 'sensitive relation privileges are unsafe'
  where exists(
    select 1
    from restricted_relations r
    join pg_namespace n on n.nspname=r.schema_name
    join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
    cross join lateral aclexplode(coalesce(c.relacl,acldefault(
      (case when c.relkind='S' then 'S' else 'r' end)::"char",c.relowner
	    ))) acl
	    where acl.grantee<>c.relowner
	  ) or exists(
	    select 1
	    from restricted_relations r
	    join pg_namespace n on n.nspname=r.schema_name
	    join pg_class c on c.relnamespace=n.oid and c.relname=r.relation_name
	    join pg_attribute a on a.attrelid=c.oid and a.attnum>0 and not a.attisdropped
	    cross join lateral aclexplode(a.attacl) acl
	    where acl.grantee<>c.relowner
	  )
  union all
  select 'sensitive routine privileges are unsafe'
  where exists(
    select 1
    from restricted_routines r
    join pg_proc p on p.oid=to_regprocedure(r.signature)
    cross join lateral aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) acl
	    where acl.grantee<>p.proowner
  )
  union all
  select 'schema storage owner or CREATE privileges are unsafe'
  where coalesce((select
    n.nspowner<>(select datdba from pg_database where datname=current_database())
    or exists(select 1 from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
      where acl.privilege_type='CREATE' and acl.grantee not in (n.nspowner,(select datdba from pg_database where datname=current_database())))
    or exists(select 1 from pg_roles r where not r.rolsuper
      and r.oid<>(select datdba from pg_database where datname=current_database())
      and has_schema_privilege(r.oid,n.oid,'CREATE'))
    from pg_namespace n where n.nspname='storage'),true)
  union all
  select 'schema public CREATE privileges are unsafe'
  where coalesce((select
    not (n.nspowner=(select datdba from pg_database where datname=current_database()) or pg_get_userbyid(n.nspowner)='pg_database_owner')
    or exists(select 1 from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
      where acl.privilege_type='CREATE' and acl.grantee not in (n.nspowner,(select datdba from pg_database where datname=current_database())))
    or exists(select 1 from pg_roles r where not r.rolsuper
      and r.oid<>(select datdba from pg_database where datname=current_database())
      and r.rolname<>'pg_database_owner' and has_schema_privilege(r.oid,n.oid,'CREATE'))
    from pg_namespace n where n.nspname='public'),true)
  union all
  select 'schema pgboss_v10 owner or CREATE privileges are unsafe'
  where coalesce((select
    n.nspowner<>(select datdba from pg_database where datname=current_database())
    or exists(select 1 from aclexplode(coalesce(n.nspacl,acldefault('n',n.nspowner))) acl
      where acl.privilege_type='CREATE' and acl.grantee not in (n.nspowner,(select datdba from pg_database where datname=current_database())))
    or exists(select 1 from pg_roles r where not r.rolsuper
      and r.oid<>(select datdba from pg_database where datname=current_database())
      and has_schema_privilege(r.oid,n.oid,'CREATE'))
    from pg_namespace n where n.nspname='pgboss_v10'),true)
  union all
  select 'managed database object ownership is unsafe'
  where exists(
    select 1 from pg_class c join pg_namespace n on n.oid=c.relnamespace
    where c.relkind in ('r','p','v','m','S','f')
      and c.relowner<>(select datdba from pg_database where datname=current_database())
      and (
        n.nspname in ('storage','pgboss_v10')
        or (n.nspname='public' and c.relname in (
          'tenants','tenants_cursor_id_seq','tenants_s3_credentials','tenants_jwks',
          'iceberg_catalogs','iceberg_namespaces','iceberg_tables','shard','shard_id_seq',
          'shard_slots','shard_reservation','event_upgrades','event_upgrades_id_seq','go_legacy_event_upgrades'
        ))
      )
  ) or exists(
    select 1 from pg_proc p join pg_namespace n on n.oid=p.pronamespace
    where p.proowner<>(select datdba from pg_database where datname=current_database())
      and (
	        n.nspname in ('storage','pgboss_v10')
	        or (n.nspname='public' and p.proname in (
	          'tenants_migration_generation_fence_trigger',
	          'tenants_update_notify_trigger','tenants_delete_notify_trigger',
          'tenants_s3_credentials_update_notify_trigger','tenants_s3_credentials_delete_notify_trigger',
          'tenants_jwks_update_notify_trigger','tenants_jwks_delete_notify_trigger'
        ))
      )
  ) or exists(
    select 1 from pg_type t join pg_namespace n on n.oid=t.typnamespace
    where n.nspname in ('storage','pgboss_v10') and t.typtype in ('e','d')
      and t.typowner<>(select datdba from pg_database where datname=current_database())
  )
  union all
  select 'routine pgboss_v10.create_queue(text,json) missing'
  where to_regprocedure('pgboss_v10.create_queue(text,json)') is null
  union all
  select 'pgboss_v10 ownership marker is missing or stale'
  where not exists(
    select 1 from pgboss_v10.go_storage_queue_identity
    where singleton=true and version=$1
  )
  union all
  select 'pgboss_v10 schema version is below 25'
  where coalesce((select max(version) from pgboss_v10.version),0)<25
  union all
  select 'storage.buckettype labels are incompatible'
  where coalesce((select array_agg(e.enumlabel::text order by e.enumsortorder)
                  from pg_type t join pg_namespace n on n.oid=t.typnamespace
                  join pg_enum e on e.enumtypid=t.oid
                  where n.nspname='storage' and t.typname='buckettype'),array[]::text[])
	      <>array['STANDARD','ANALYTICS','VECTOR']::text[]
)
select issue from issues order by issue limit 8`
