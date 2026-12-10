package vector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestPGVectorHNSWAndReservationIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := "pgvector-" + suffix[:24]
	indexName := "index-" + suffix[:12]
	service := NewWithOptions(db, Options{
		Backend:          BackendPGVector,
		TenantID:         "vector-test",
		MaxBuckets:       10_000,
		MaxIndexes:       100,
		LimitsConfigured: true,
		StoreMigrations:  true,
	})
	if err := service.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(context.Background(), "drop table if exists "+service.pgVectorTableIdentifier(bucket, indexName))
			_, _ = tx.Exec(context.Background(), `delete from public.shard_reservation r using public.shard s where r.shard_id=s.id and s.kind=$1 and s.shard_key=$2`, vectorResourceKind, "pgvector__"+bucket)
			_, _ = tx.Exec(context.Background(), `delete from storage.buckets_vectors where id=$1`, bucket)
			_, _ = tx.Exec(context.Background(), `delete from public.shard where kind=$1 and shard_key=$2`, vectorResourceKind, "pgvector__"+bucket)
			return nil
		})
	})

	if err := service.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	staleResourceIDs := []string{
		vectorResourceID(bucket, "expired-pending"),
		vectorResourceID(bucket, "cancelled"),
		vectorResourceID(bucket, "expired"),
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var shardID int64
		if err := tx.QueryRow(t.Context(), `insert into public.shard(kind,shard_key,capacity,status,next_slot)
			values($1,$2,10000,'active',3) returning id`, vectorResourceKind, "pgvector__"+bucket).Scan(&shardID); err != nil {
			return err
		}
		for slotNo := range staleResourceIDs {
			if _, err := tx.Exec(t.Context(), `insert into public.shard_slots(shard_id,slot_no,tenant_id) values($1,$2,$3)`, shardID, slotNo, fmt.Sprintf("stale-tenant-%d", slotNo)); err != nil {
				return err
			}
		}
		fixtures := []struct {
			status        string
			leaseInterval string
		}{
			{status: "pending", leaseInterval: "-1 hour"},
			{status: "cancelled", leaseInterval: "1 hour"},
			{status: "expired", leaseInterval: "1 hour"},
		}
		for slotNo, fixture := range fixtures {
			if _, err := tx.Exec(t.Context(), `insert into public.shard_reservation(id,kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at)
				values($1,$2,$3,$4,$5,$6,$7,now()+($8::text)::interval)`, uuid.NewString(), vectorResourceKind, fmt.Sprintf("stale-tenant-%d", slotNo), staleResourceIDs[slotNo], shardID, slotNo, fixture.status, fixture.leaseInterval); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.CreateIndex(t.Context(), Index{
		Bucket: bucket, Name: indexName, DataType: "float32", Dimension: 2,
		DistanceMetric: "cosine", NonFilterable: []string{"private"},
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var accessMethod, status, shardKey string
		var slotNo, staleReservations, releasedSlots int
		if err := tx.QueryRow(t.Context(), `select am.amname from pg_class idx join pg_am am on am.oid=idx.relam where idx.relname=$1`, service.pgVectorTableName(bucket, indexName)+"_hnsw").Scan(&accessMethod); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select r.status,s.shard_key,r.slot_no from public.shard_reservation r join public.shard s on s.id=r.shard_id where r.tenant_id=$1 and r.kind=$2 and r.resource_id=$3`, "vector-test", vectorResourceKind, vectorResourceID(bucket, indexName)).Scan(&status, &shardKey, &slotNo); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_reservation where resource_id=any($1)`, staleResourceIDs).Scan(&staleReservations); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_slots sl join public.shard s on s.id=sl.shard_id where s.kind=$1 and s.shard_key=$2 and sl.slot_no in (1,2) and sl.tenant_id is null and sl.resource_id is null`, vectorResourceKind, "pgvector__"+bucket).Scan(&releasedSlots); err != nil {
			return err
		}
		if accessMethod != "hnsw" || status != "confirmed" || shardKey != "pgvector__"+bucket || slotNo != 0 || staleReservations != 0 || releasedSlots != 2 {
			return errors.New("physical HNSW or reservation state does not match")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := service.Put(t.Context(), bucket, indexName, []Item{
		{Key: "closest", Data: []float64{1, 0}, Metadata: map[string]any{"kind": "red", "score": 10, "zero": json.Number("-0"), "unsafe": json.Number("9007199254740992"), "tags": []any{"blue", "green"}, "private": "hidden"}},
		{Key: "second", Data: []float64{0.9, 0.1}, Metadata: map[string]any{"kind": "red", "score": 9}},
		{Key: "far", Data: []float64{0, 1}, Metadata: map[string]any{"kind": "blue", "score": 1}},
		{Key: "tie-b", Data: []float64{0.5, 0.5}, Metadata: map[string]any{"group": "tie"}},
		{Key: "tie-a", Data: []float64{0.5, 0.5}, Metadata: map[string]any{"group": "tie"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `set local enable_seqscan=off`); err != nil {
			return err
		}
		annQuery := pgVectorOrderedANNQuery(service.pgVectorTableIdentifier(bucket, indexName), "true", "<=>", "$2", false, true)
		rows, err := tx.Query(t.Context(), "explain "+annQuery, "[1,0]", 1)
		if err != nil {
			return err
		}
		defer rows.Close()
		plan := ""
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			plan += line + "\n"
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if !strings.Contains(plan, service.pgVectorTableName(bucket, indexName)+"_hnsw") {
			return errors.New("nearest-neighbour plan did not use the HNSW index: " + plan)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	listed, next, err := service.List(t.Context(), bucket, indexName, "", 10, 0, 0, true, true)
	if err != nil || next != "" || len(listed) != 5 || len(listed[0].Data) != 2 {
		t.Fatalf("List()=%+v next=%q error=%v", listed, next, err)
	}
	keysOnly, _, err := service.List(t.Context(), bucket, indexName, "", 10, 0, 0, false, false)
	if err != nil || len(keysOnly) != 5 || keysOnly[0].Data != nil || keysOnly[0].Metadata != nil {
		t.Fatalf("keys-only List()=%+v error=%v", keysOnly, err)
	}
	got, err := service.Get(t.Context(), bucket, indexName, []string{"closest"}, true, true)
	if err != nil || len(got) != 1 || got[0].Key != "closest" || got[0].Metadata["kind"] != "red" {
		t.Fatalf("Get()=%+v error=%v", got, err)
	}
	dataOnly, err := service.Get(t.Context(), bucket, indexName, []string{"closest"}, true, false)
	if err != nil || len(dataOnly) != 1 || len(dataOnly[0].Data) != 2 || dataOnly[0].Metadata != nil {
		t.Fatalf("data-only Get()=%+v error=%v", dataOnly, err)
	}
	metadataOnly, err := service.Get(t.Context(), bucket, indexName, []string{"closest"}, false, true)
	if err != nil || len(metadataOnly) != 1 || metadataOnly[0].Data != nil || metadataOnly[0].Metadata["kind"] != "red" {
		t.Fatalf("metadata-only Get()=%+v error=%v", metadataOnly, err)
	}
	filter := map[string]any{"$and": []any{
		map[string]any{"kind": "red"},
		map[string]any{"score": map[string]any{"$gte": float64(10)}},
		map[string]any{"tags": map[string]any{"$in": []any{"blue"}}},
	}}
	queried, metric, err := service.Query(t.Context(), bucket, indexName, []float64{1, 0}, filter, 1, true, true)
	if err != nil || metric != "cosine" || len(queried) != 1 || queried[0].Key != "closest" || queried[0].Distance == nil || math.Abs(*queried[0].Distance) > 1e-6 {
		t.Fatalf("Query()=%+v metric=%q error=%v", queried, metric, err)
	}
	tied, _, err := service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"group": "tie"}, 2, true, true)
	if err != nil || len(tied) != 2 || tied[0].Key != "tie-a" || tied[1].Key != "tie-b" ||
		tied[0].Distance == nil || tied[1].Distance == nil || *tied[0].Distance != *tied[1].Distance ||
		tied[0].Metadata["group"] != "tie" || tied[1].Metadata["group"] != "tie" {
		t.Fatalf("stable tied Query(returnDistance=true)=%+v error=%v", tied, err)
	}
	tiedWithoutDistance, _, err := service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"group": "tie"}, 2, false, false)
	if err != nil || len(tiedWithoutDistance) != 2 || tiedWithoutDistance[0].Key != "tie-a" || tiedWithoutDistance[1].Key != "tie-b" ||
		tiedWithoutDistance[0].Distance != nil || tiedWithoutDistance[1].Distance != nil ||
		tiedWithoutDistance[0].Metadata != nil || tiedWithoutDistance[1].Metadata != nil {
		t.Fatalf("stable tied Query(returnDistance=false)=%+v error=%v", tiedWithoutDistance, err)
	}
	// Native pgvector filters compare primitive text, including values inside
	// arrays; retain that observable behavior rather than JSONB type equality.
	queried, _, err = service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"score": "10"}, 1, false, false)
	if err != nil || len(queried) != 1 || queried[0].Key != "closest" {
		t.Fatalf("text-compatible Query()=%+v error=%v", queried, err)
	}
	queried, _, err = service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"score": map[string]any{"$eq": json.Number("1e1")}}, 1, false, false)
	if err != nil || len(queried) != 1 || queried[0].Key != "closest" {
		t.Fatalf("exponent-canonical equality Query()=%+v error=%v", queried, err)
	}
	queried, _, err = service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"zero": map[string]any{"$in": []any{json.Number("-0")}}}, 1, false, false)
	if err != nil || len(queried) != 1 || queried[0].Key != "closest" {
		t.Fatalf("negative-zero canonical $in Query()=%+v error=%v", queried, err)
	}
	queried, _, err = service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"unsafe": map[string]any{"$in": []any{json.Number("9007199254740993")}}}, 1, false, false)
	if err != nil || len(queried) != 1 || queried[0].Key != "closest" {
		t.Fatalf("unsafe-integer canonical $in Query()=%+v error=%v", queried, err)
	}
	queried, _, err = service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"score": map[string]any{"$nin": []any{json.Number("1e1")}}}, 1, false, false)
	if err != nil || len(queried) != 1 || queried[0].Key != "second" {
		t.Fatalf("exponent-canonical $nin Query()=%+v error=%v", queried, err)
	}
	if _, _, err := service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"private": "hidden"}, 1, false, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("query on non-filterable metadata error=%v", err)
	}

	if err := service.Delete(t.Context(), bucket, indexName, []string{"far"}); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteIndex(t.Context(), bucket, indexName); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var tableExists bool
		var reservations, usedSlots int
		if err := tx.QueryRow(t.Context(), `select to_regclass($1) is not null`, "storage_vectors."+service.pgVectorTableName(bucket, indexName)).Scan(&tableExists); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_reservation where resource_id=$1`, vectorResourceID(bucket, indexName)).Scan(&reservations); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_slots where resource_id=$1`, vectorResourceID(bucket, indexName)).Scan(&usedSlots); err != nil {
			return err
		}
		if tableExists || reservations != 0 || usedSlots != 0 {
			return errors.New("physical index or reservation was not released")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteBucket(t.Context(), bucket); err != nil {
		t.Fatalf("second idempotent DeleteBucket() error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var shards int
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard where kind=$1 and shard_key=$2`, vectorResourceKind, "pgvector__"+bucket).Scan(&shards); err != nil {
			return err
		}
		if shards != 0 {
			return errors.New("empty bucket vector shard was not removed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	t.Run("same database delete saga does not nest a one-connection pool", func(t *testing.T) {
		one := 1
		singleConnectionDB, err := database.OpenWithMaxConnections(t.Context(), databaseURL, &one)
		if err != nil {
			t.Fatal(err)
		}
		defer singleConnectionDB.Close()
		oneBucket := "one-connection-" + suffix[:18]
		oneIndex := "index-" + suffix[:12]
		oneService := NewWithOptions(singleConnectionDB, Options{
			Backend: BackendPGVector, TenantID: "one-connection-test",
			MaxBuckets: 10_000, MaxIndexes: 100, LimitsConfigured: true,
		})
		if err := oneService.Ready(t.Context()); err != nil {
			t.Fatalf("initialize one-connection physical database binding: %v", err)
		}
		cleanupCtx := context.Background()
		defer func() {
			_ = singleConnectionDB.Super(cleanupCtx, func(tx pgx.Tx) error {
				_, _ = tx.Exec(cleanupCtx, "drop table if exists "+oneService.pgVectorTableIdentifier(oneBucket, oneIndex))
				_, _ = tx.Exec(cleanupCtx, `delete from storage.vector_index_deletions where bucket_id=$1`, oneBucket)
				_, _ = tx.Exec(cleanupCtx, `delete from storage.vector_indexes where bucket_id=$1`, oneBucket)
				_, _ = tx.Exec(cleanupCtx, `delete from storage.buckets_vectors where id=$1`, oneBucket)
				return nil
			})
		}()
		operationCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if err := oneService.CreateBucket(operationCtx, oneBucket); err != nil {
			t.Fatal(err)
		}
		if err := oneService.CreateIndex(operationCtx, Index{
			Bucket: oneBucket, Name: oneIndex, DataType: "float32", Dimension: 2, DistanceMetric: "cosine",
		}); err != nil {
			t.Fatal(err)
		}
		crashErr := errors.New("injected same-database delete interruption")
		oneService.pgVectorDeleteCheckpoint = func(stage string) error {
			if stage == pgVectorDeleteAfterPhysicalDrop {
				return crashErr
			}
			return nil
		}
		if err := oneService.DeleteIndex(operationCtx, oneBucket, oneIndex); !errors.Is(err, crashErr) {
			t.Fatalf("DeleteIndex() interruption with MaxConns=1 = %v", err)
		}
		oneService.pgVectorDeleteCheckpoint = nil
		if _, err := oneService.GetIndex(operationCtx, oneBucket, oneIndex); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetIndex() same-database saga recovery with MaxConns=1 = %v", err)
		}
		if err := oneService.DeleteBucket(operationCtx, oneBucket); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPGVectorDeletionReconcileUsesBoundedKeysetBatchesIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	service := NewWithOptions(db, Options{
		Backend: BackendPGVector, TenantID: "vector-batch-test",
		MaxBuckets: 10_000, MaxIndexes: 100, LimitsConfigured: true,
		StoreMigrations: true,
	})
	if err := service.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}

	bucket := "reconcile-batch-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, err := tx.Exec(context.Background(), `delete from storage.vector_index_deletions where tenant_id=$1 and bucket_id=$2`, service.tenantID, bucket)
			return err
		})
	})
	var physicalDatabaseID string
	var physicalDatabaseName string
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var err error
		physicalDatabaseID, err = pgVectorPhysicalDatabaseIdentityTx(t.Context(), tx)
		if err != nil {
			return err
		}
		physicalDatabaseName, err = pgVectorPhysicalDatabaseNameTx(t.Context(), tx)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	intentCount := pgVectorDeletionReconcileBatchSize*2 + 1
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		for number := 0; number < intentCount; number++ {
			name := fmt.Sprintf("pending-%04d", number)
			if _, err := tx.Exec(t.Context(), `
insert into storage.vector_index_deletions(
  tenant_id,bucket_id,index_name,index_id,physical_table_name,
  physical_database_id,physical_database_name
) values($1,$2,$3,$4,$5,$6,$7)`, service.tenantID, bucket, name, uuid.New(),
				service.pgVectorTableName(bucket, name), physicalDatabaseID, physicalDatabaseName); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := service.reconcilePGVectorDeletions(t.Context(), bucket); err != nil {
		t.Fatalf("reconcile %d intents across bounded batches: %v", intentCount, err)
	}
	var remaining int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*)::int from storage.vector_index_deletions where tenant_id=$1 and bucket_id=$2`, service.tenantID, bucket).Scan(&remaining)
	}); err != nil {
		t.Fatal(err)
	}
	if remaining != 0 {
		t.Fatalf("pending deletion intents after batched reconciliation = %d, want 0", remaining)
	}
}
