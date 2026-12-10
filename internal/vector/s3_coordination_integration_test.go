package vector

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

type s3StoreCall struct {
	Operation string
	Bucket    string
	Index     string
}

type recordingS3Store struct {
	mu             sync.Mutex
	calls          []s3StoreCall
	createFailures map[string]int
	beforeDelete   func(string, string)
}

func (s *recordingS3Store) record(operation, bucket, index string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, s3StoreCall{Operation: operation, Bucket: bucket, Index: index})
}

func (s *recordingS3Store) CreateIndex(_ context.Context, bucket, index string, _ Index) error {
	s.record("create-index", bucket, index)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.createFailures[index] > 0 {
		s.createFailures[index]--
		return &S3ProviderError{StatusCode: 500, Code: "InternalError", Message: "injected ambiguous create failure"}
	}
	return nil
}

func (s *recordingS3Store) DeleteIndex(_ context.Context, bucket, index string) error {
	s.record("delete-index", bucket, index)
	s.mu.Lock()
	beforeDelete := s.beforeDelete
	s.mu.Unlock()
	if beforeDelete != nil {
		beforeDelete(bucket, index)
	}
	return nil
}

func (s *recordingS3Store) Put(_ context.Context, bucket, index string, _ []Item) error {
	s.record("put", bucket, index)
	return nil
}

func (s *recordingS3Store) List(_ context.Context, bucket, index, _ string, _, _, _ int, _, _ bool) ([]Item, string, error) {
	s.record("list", bucket, index)
	return []Item{{Key: "one"}}, "opaque-provider-token", nil
}

func (s *recordingS3Store) Get(_ context.Context, bucket, index string, _ []string, _, _ bool) ([]Item, error) {
	s.record("get", bucket, index)
	return []Item{{Key: "one"}}, nil
}

func (s *recordingS3Store) Delete(_ context.Context, bucket, index string, _ []string) error {
	s.record("delete-vectors", bucket, index)
	return nil
}

func (s *recordingS3Store) Query(_ context.Context, bucket, index string, _ []float64, _ map[string]any, _ int, _, _ bool) ([]Item, string, error) {
	s.record("query", bucket, index)
	return []Item{{Key: "one"}}, "cosine", nil
}

func (s *recordingS3Store) snapshot() []s3StoreCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]s3StoreCall(nil), s.calls...)
}

// This test exercises the same public.shard/public.shard_slots/
// public.shard_reservation state used by the native multitenant ShardCatalog.
// GO_STORAGE_TEST_DATABASE_URL must point at a disposable PostgreSQL database.
func TestS3MultitenantShardRoutingAndCompensationIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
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

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	tenantID := "vector-s3-tenant-" + suffix
	logicalBucket := "logical-" + suffix
	shardA := "vector-a-" + suffix
	shardB := "vector-b-" + suffix
	failedIndex := "failed-" + suffix
	commitFailedIndex := "commit-failed-" + suffix
	firstIndex := "first-" + suffix
	secondIndex := "second-" + suffix
	physicalFailed := tenantID + "-" + failedIndex
	physicalFirst := tenantID + "-" + firstIndex

	store := &recordingS3Store{createFailures: map[string]int{physicalFailed: 1}}
	service := NewWithOptions(db, Options{
		Backend:          BackendS3,
		TenantID:         tenantID,
		MaxBuckets:       10,
		MaxIndexes:       10,
		LimitsConfigured: true,
		S3Buckets:        []string{shardA, shardB},
		S3Store:          store,
		CoordinationDB:   db,
		MultiTenant:      true,
	})
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, _ = tx.Exec(cleanupCtx, `delete from storage.buckets_vectors where id=$1`, logicalBucket)
			_, _ = tx.Exec(cleanupCtx, `
delete from public.shard_reservation r using public.shard s
where r.shard_id=s.id and s.kind=$1 and s.shard_key=any($2::text[])`, vectorResourceKind, []string{shardA, shardB})
			_, _ = tx.Exec(cleanupCtx, `
delete from public.shard_slots sl using public.shard s
where sl.shard_id=s.id and s.kind=$1 and s.shard_key=any($2::text[])`, vectorResourceKind, []string{shardA, shardB})
			_, _ = tx.Exec(cleanupCtx, `delete from public.shard where kind=$1 and shard_key=any($2::text[])`, vectorResourceKind, []string{shardA, shardB})
			return nil
		})
	})

	if err := service.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		// A capacity of one makes distribution observable without creating ten
		// thousand indexes. Native selection bin-packs and then uses shard_key as
		// the deterministic tie breaker.
		_, err := tx.Exec(t.Context(), `
update public.shard set capacity=1,next_slot=0
where kind=$1 and shard_key=any($2::text[])`, vectorResourceKind, []string{shardA, shardB})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.CreateBucket(t.Context(), logicalBucket); err != nil {
		t.Fatal(err)
	}

	index := func(name string) Index {
		return Index{Bucket: logicalBucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
	}

	// A deferred control-plane failure reproduces a commit error after the
	// provider create and reservation confirmation both returned success. The
	// generation recheck must detect that confirmation did not commit, remove
	// the physical index, logical metadata and exact reservation, and free the
	// slot for the next create.
	commitBlocker := pgx.Identifier{"public", "vector_create_commit_blocker_" + suffix}.Sanitize()
	commitTrigger := pgx.Identifier{"vector_create_commit_trigger_" + suffix}.Sanitize()
	dropCommitBlocker := func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(context.Background(), "drop trigger if exists "+commitTrigger+" on public.shard_reservation")
			_, _ = tx.Exec(context.Background(), "drop function if exists "+commitBlocker+"()")
			return nil
		})
	}
	t.Cleanup(dropCommitBlocker)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "create function "+commitBlocker+"() returns trigger language plpgsql as $$ begin if new.status='confirmed' then raise exception 'injected vector create commit failure'; end if; return new; end $$"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "create constraint trigger "+commitTrigger+" after update on public.shard_reservation deferrable initially deferred for each row execute function "+commitBlocker+"()")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	commitCallsBefore := len(store.snapshot())
	if err := service.CreateIndex(t.Context(), index(commitFailedIndex)); err == nil {
		t.Fatal("CreateIndex unexpectedly succeeded with a deferred confirmation commit failure")
	}
	commitCalls := store.snapshot()[commitCallsBefore:]
	if len(commitCalls) < 2 || commitCalls[0].Operation != "create-index" || commitCalls[1].Operation != "delete-index" {
		t.Fatalf("commit-failure compensation calls = %#v", commitCalls)
	}
	if _, err := service.GetIndex(t.Context(), logicalBucket, commitFailedIndex); !errors.Is(err, ErrNotFound) {
		t.Fatalf("commit-failure logical metadata error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var reservations, slots int
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_reservation where tenant_id=$1 and resource_id=$2`, tenantID, vectorResourceID(logicalBucket, commitFailedIndex)).Scan(&reservations); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_slots where resource_id=$1`, vectorResourceID(logicalBucket, commitFailedIndex)).Scan(&slots); err != nil {
			return err
		}
		if reservations != 0 || slots != 0 {
			t.Fatalf("commit-failure retained reservations=%d slots=%d", reservations, slots)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dropCommitBlocker()

	if err := service.CreateIndex(t.Context(), index(failedIndex)); !errors.Is(err, ErrProviderFailure) {
		t.Fatalf("ambiguous CreateIndex error = %T %v", err, err)
	}
	if _, err := service.GetIndex(t.Context(), logicalBucket, failedIndex); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed create logical metadata error = %v", err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		var reservations, usedSlots int
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_reservation where tenant_id=$1 and resource_id=$2`, tenantID, vectorResourceID(logicalBucket, failedIndex)).Scan(&reservations); err != nil {
			return err
		}
		if err := tx.QueryRow(t.Context(), `select count(*) from public.shard_slots where tenant_id=$1 or resource_id=$2`, tenantID, vectorResourceID(logicalBucket, failedIndex)).Scan(&usedSlots); err != nil {
			return err
		}
		if reservations != 0 || usedSlots != 0 {
			t.Fatalf("failed create retained reservations=%d slots=%d", reservations, usedSlots)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	calls := store.snapshot()
	if len(calls) < 2 || calls[len(calls)-2] != (s3StoreCall{Operation: "create-index", Bucket: shardA, Index: physicalFailed}) || calls[len(calls)-1] != (s3StoreCall{Operation: "delete-index", Bucket: shardA, Index: physicalFailed}) {
		t.Fatalf("failed create compensation calls = %#v", calls)
	}

	// Reproduce a process death after logical metadata committed but before a
	// shard was reserved. Retrying the same CreateIndex repairs the orphan
	// instead of returning a permanent Conflict/NoAvailableShard pair.
	orphanIndex := "orphan-" + suffix
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), `
insert into storage.vector_indexes(
  bucket_id,name,data_type,dimension,distance_metric,metadata_configuration
) values($1,$2,'float32',2,'cosine',null)`, logicalBucket, orphanIndex)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.CreateIndex(t.Context(), index(orphanIndex)); err != nil {
		t.Fatalf("recover orphan logical index: %v", err)
	}
	orphanPlacement, err := service.resolveS3Placement(t.Context(), logicalBucket, orphanIndex)
	if err != nil || orphanPlacement.Bucket != shardA {
		t.Fatalf("recovered orphan placement = %#v err=%v", orphanPlacement, err)
	}
	if err := service.DeleteIndex(t.Context(), logicalBucket, orphanIndex); err != nil {
		t.Fatalf("delete recovered orphan index: %v", err)
	}

	if err := service.CreateIndex(t.Context(), index(firstIndex)); err != nil {
		t.Fatal(err)
	}
	if err := service.CreateIndex(t.Context(), index(secondIndex)); err != nil {
		t.Fatal(err)
	}
	firstPlacement, err := service.resolveS3Placement(t.Context(), logicalBucket, firstIndex)
	if err != nil {
		t.Fatal(err)
	}
	secondPlacement, err := service.resolveS3Placement(t.Context(), logicalBucket, secondIndex)
	if err != nil {
		t.Fatal(err)
	}
	if firstPlacement.Bucket != shardA || secondPlacement.Bucket != shardB {
		t.Fatalf("placements = first:%q second:%q, want %q/%q", firstPlacement.Bucket, secondPlacement.Bucket, shardA, shardB)
	}

	// Configuration order is not routing state. Existing operations must resolve
	// the confirmed reservation even after an order change or process restart.
	service.s3Buckets = []string{shardB, shardA}
	if err := service.Put(t.Context(), logicalBucket, firstIndex, []Item{{Key: "one", Data: []float64{1, 0}}}); err != nil {
		t.Fatal(err)
	}
	items, next, err := service.List(t.Context(), logicalBucket, firstIndex, "provider-token", 1, 1, 0, false, false)
	if err != nil || len(items) != 1 || next != "opaque-provider-token" {
		t.Fatalf("List() = %#v next=%q err=%v", items, next, err)
	}
	if _, err := service.Get(t.Context(), logicalBucket, firstIndex, []string{"one"}, false, false); err != nil {
		t.Fatal(err)
	}
	if _, metric, err := service.Query(t.Context(), logicalBucket, firstIndex, []float64{1, 0}, nil, 1, false, false); err != nil || metric != "cosine" {
		t.Fatalf("Query metric=%q err=%v", metric, err)
	}
	if err := service.Delete(t.Context(), logicalBucket, firstIndex, []string{"one"}); err != nil {
		t.Fatal(err)
	}
	for _, call := range store.snapshot() {
		if call.Index == physicalFirst && call.Operation != "create-index" && call.Bucket != shardA {
			t.Fatalf("operation lost stable placement: %#v", call)
		}
	}

	var deleteSawConfirmedReservation bool
	store.mu.Lock()
	store.beforeDelete = func(bucket, index string) {
		if bucket != shardA || index != physicalFirst {
			return
		}
		err := db.Super(context.Background(), func(tx pgx.Tx) error {
			return tx.QueryRow(context.Background(), `
select exists(
  select 1 from public.shard_reservation
  where tenant_id=$1 and kind=$2 and resource_id=$3 and status='confirmed'
)`, tenantID, vectorResourceKind, vectorResourceID(logicalBucket, firstIndex)).Scan(&deleteSawConfirmedReservation)
		})
		if err != nil {
			t.Errorf("inspect reservation during physical delete: %v", err)
		}
	}
	store.mu.Unlock()

	// A tenant-metadata delete/commit failure happens after the provider delete.
	// The confirmed placement must remain assigned so the retry can observe a
	// provider NotFound and finish safely without routing another index there.
	metadataBlocker := pgx.Identifier{"storage", "vector_delete_blocker_" + suffix}.Sanitize()
	metadataTrigger := pgx.Identifier{"vector_delete_trigger_" + suffix}.Sanitize()
	dropMetadataBlocker := func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(context.Background(), "drop trigger if exists "+metadataTrigger+" on storage.vector_indexes")
			_, _ = tx.Exec(context.Background(), "drop function if exists "+metadataBlocker+"()")
			return nil
		})
	}
	t.Cleanup(dropMetadataBlocker)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "create function "+metadataBlocker+"() returns trigger language plpgsql as $$ begin raise exception 'injected vector metadata delete failure'; end $$"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "create trigger "+metadataTrigger+" before delete on storage.vector_indexes for each row execute function "+metadataBlocker+"()")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteIndex(t.Context(), logicalBucket, firstIndex); err == nil {
		t.Fatal("DeleteIndex unexpectedly succeeded with failing metadata trigger")
	}
	if _, err := service.GetIndex(t.Context(), logicalBucket, firstIndex); err != nil {
		t.Fatalf("failed metadata delete did not retain logical index: %v", err)
	}
	if placement, err := service.resolveS3Placement(t.Context(), logicalBucket, firstIndex); err != nil || placement.Bucket != shardA {
		t.Fatalf("failed metadata delete did not retain placement: %#v err=%v", placement, err)
	}
	dropMetadataBlocker()
	if err := service.DeleteIndex(t.Context(), logicalBucket, firstIndex); err != nil {
		t.Fatalf("retry DeleteIndex after metadata failure: %v", err)
	}
	if !deleteSawConfirmedReservation {
		t.Fatal("physical DeleteIndex did not run before shard reservation release")
	}
	if _, err := service.resolveS3Placement(t.Context(), logicalBucket, firstIndex); !errors.Is(err, ErrProviderFailure) {
		t.Fatalf("released placement error = %T %v", err, err)
	}

	store.mu.Lock()
	store.beforeDelete = nil
	store.mu.Unlock()

	// A control-plane release failure occurs after the logical delete commits.
	// Keep the confirmed generation fenced; a retry with no logical row detects
	// and finishes this orphaned delete.
	reservationBlocker := pgx.Identifier{"public", "vector_reservation_delete_blocker_" + suffix}.Sanitize()
	reservationTrigger := pgx.Identifier{"vector_reservation_delete_trigger_" + suffix}.Sanitize()
	dropReservationBlocker := func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(context.Background(), "drop trigger if exists "+reservationTrigger+" on public.shard_reservation")
			_, _ = tx.Exec(context.Background(), "drop function if exists "+reservationBlocker+"()")
			return nil
		})
	}
	t.Cleanup(dropReservationBlocker)
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "create function "+reservationBlocker+"() returns trigger language plpgsql as $$ begin raise exception 'injected vector reservation release failure'; end $$"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "create trigger "+reservationTrigger+" before delete on public.shard_reservation for each row execute function "+reservationBlocker+"()")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteIndex(t.Context(), logicalBucket, secondIndex); !errors.Is(err, ErrProviderFailure) {
		t.Fatalf("release failure error = %T %v", err, err)
	}
	if _, err := service.GetIndex(t.Context(), logicalBucket, secondIndex); !errors.Is(err, ErrNotFound) {
		t.Fatalf("logical row after release failure = %v", err)
	}
	if placement, err := service.resolveS3Placement(t.Context(), logicalBucket, secondIndex); err != nil || placement.Bucket != shardB {
		t.Fatalf("release failure did not retain placement: %#v err=%v", placement, err)
	}
	dropReservationBlocker()
	if err := service.DeleteIndex(t.Context(), logicalBucket, secondIndex); err != nil {
		t.Fatalf("retry orphaned DeleteIndex after release failure: %v", err)
	}
	if err := service.DeleteBucket(t.Context(), logicalBucket); err != nil {
		t.Fatal(err)
	}
}
