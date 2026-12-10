package vector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// GO_STORAGE_TEST_DATABASE_URL must point at a disposable maintenance
// database. This test creates/reuses the fixed storage_vectors database, just
// like VECTOR_DATABASE_CREATE=true in native single-tenant Storage.
func TestDedicatedPGVectorDatabaseTopologyIntegration(t *testing.T) {
	maintenanceURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if maintenanceURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	metadataDB, err := database.Open(t.Context(), maintenanceURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(metadataDB.Close)
	if err := metadataDB.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := EnsureDedicatedDatabase(t.Context(), maintenanceURL); err != nil {
		t.Fatal(err)
	}
	physicalURL, err := DeriveDatabaseURL(maintenanceURL)
	if err != nil {
		t.Fatal(err)
	}
	physicalDB, err := database.Open(t.Context(), physicalURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(physicalDB.Close)

	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	bucket := "dedicated-" + suffix
	indexName := "index-" + suffix
	service := NewWithOptions(metadataDB, Options{
		Backend:          BackendPGVector,
		TenantID:         "single-tenant",
		MaxBuckets:       10,
		MaxIndexes:       10,
		LimitsConfigured: true,
		StoreMigrations:  true,
		VectorDB:         physicalDB,
	})
	if err := service.Ready(t.Context()); err != nil {
		t.Fatal(err)
	}
	physicalNames := []string{indexName}
	legacyTables := []string{}
	t.Cleanup(func() {
		cleanupCtx := context.Background()
		_ = physicalDB.Super(cleanupCtx, func(tx pgx.Tx) error {
			for _, name := range physicalNames {
				_, _ = tx.Exec(cleanupCtx, "drop table if exists "+service.pgVectorTableIdentifier(bucket, name))
			}
			for _, table := range legacyTables {
				_, _ = tx.Exec(cleanupCtx, "drop table if exists "+pgx.Identifier{"storage_vectors", table}.Sanitize())
			}
			return nil
		})
		_ = metadataDB.Super(cleanupCtx, func(tx pgx.Tx) error {
			_, _ = tx.Exec(cleanupCtx, `delete from storage.vector_index_deletions where bucket_id=$1`, bucket)
			_, _ = tx.Exec(cleanupCtx, `delete from storage.vector_indexes where bucket_id=$1`, bucket)
			_, _ = tx.Exec(cleanupCtx, `delete from storage.buckets_vectors where id=$1`, bucket)
			return nil
		})
	})

	if err := service.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	definition := Index{
		Bucket: bucket, Name: indexName, DataType: "float32", Dimension: 2,
		DistanceMetric: "cosine", NonFilterable: []string{"private"},
	}
	if err := service.CreateIndex(t.Context(), definition); err != nil {
		t.Fatal(err)
	}
	if got, want := service.pgVectorTableName(bucket, indexName), nativeFixturePGVectorTableName("single-tenant", bucket, indexName); got != want {
		t.Fatalf("Go-created physical table = %q, native mapping wants %q", got, want)
	}

	var metadataConfig []byte
	if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select metadata_configuration from storage.vector_indexes where bucket_id=$1 and name=$2`, bucket, indexName).Scan(&metadataConfig)
	}); err != nil {
		t.Fatal(err)
	}
	var decoded map[string][]string
	if err := json.Unmarshal(metadataConfig, &decoded); err != nil || len(decoded["nonFilterableMetadataKeys"]) != 1 || decoded["nonFilterableMetadataKeys"][0] != "private" {
		t.Fatalf("native metadata_configuration = %s, error=%v", metadataConfig, err)
	}

	regclass := "storage_vectors." + service.pgVectorTableName(bucket, indexName)
	var inMetadata, inPhysical bool
	if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`, regclass).Scan(&inMetadata)
	}); err != nil {
		t.Fatal(err)
	}
	if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`, regclass).Scan(&inPhysical)
	}); err != nil {
		t.Fatal(err)
	}
	if inMetadata || !inPhysical {
		t.Fatalf("physical table placement = metadata:%t dedicated:%t", inMetadata, inPhysical)
	}

	t.Run("persistent binding rejects wrong databases before any deletion intent", func(t *testing.T) {
		wrongDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_unbound_wrong_")
		wrongService := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: true, VectorDB: wrongDB,
		})

		// Simulate the first v10 -> v11 adoption. Existing logical indexes make
		// an absent binding unsafe: every expected physical relation must validate
		// before the current database may be persisted.
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `delete from storage.vector_physical_database_bindings where tenant_id=$1`, service.tenantID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := wrongService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "cannot adopt") {
			t.Fatalf("Ready() adopted wrong database for existing logical indexes = %v", err)
		}
		var bindings int
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select count(*)::int from storage.vector_physical_database_bindings where tenant_id=$1`, service.tenantID).Scan(&bindings)
		}); err != nil {
			t.Fatal(err)
		}
		if bindings != 0 {
			t.Fatalf("failed adoption persisted %d physical database bindings", bindings)
		}
		if err := service.Ready(t.Context()); err != nil {
			t.Fatalf("Ready() could not adopt the database containing every expected physical index: %v", err)
		}

		name := "binding-no-intent-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, false, true)

		if err := wrongService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("Ready() against wrong initialized database without pending intent = %v", err)
		}
		if err := wrongService.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("DeleteIndex() against wrong initialized database without pending intent = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, false, true)
		wrongCreateName := "binding-create-" + suffix
		physicalNames = append(physicalNames, wrongCreateName)
		wrongCreateDefinition := Index{Bucket: bucket, Name: wrongCreateName, DataType: "float32", Dimension: 2, DistanceMetric: "euclidean"}
		if err := wrongService.CreateIndex(t.Context(), wrongCreateDefinition); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("CreateIndex() against wrong initialized database = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, wrongCreateName, false, false, false)

		blankDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_unbound_blank_")
		if err := blankDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
create extension if not exists vector with schema public;
create schema storage_vectors;
revoke create on schema storage_vectors from public`)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		blankService := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: false, VectorDB: blankDB,
		})
		if err := blankService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity is missing") {
			t.Fatalf("Ready() against empty database without identity = %v", err)
		}
		if err := blankService.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity is missing") {
			t.Fatalf("DeleteIndex() against empty database without identity = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, false, true)

		var physicalDatabaseID string
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			var err error
			physicalDatabaseID, err = pgVectorPhysicalDatabaseIdentityTx(t.Context(), tx)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `update storage_vectors.go_storage_database_identity set id=$1 where singleton`, physicalDatabaseID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := wrongService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("Ready() against cloned UUID under a different database name = %v", err)
		}
		if err := wrongService.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("DeleteIndex() against cloned UUID under a different database name = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, false, true)

		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatalf("DeleteIndex() after restoring bound physical database = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, false, false, false)
		if err := service.CreateIndex(t.Context(), wrongCreateDefinition); err != nil {
			t.Fatalf("CreateIndex() after restoring bound physical database = %v", err)
		}
		if err := service.DeleteIndex(t.Context(), bucket, wrongCreateName); err != nil {
			t.Fatalf("DeleteIndex() restored Create fixture = %v", err)
		}
	})

	t.Run("each physical lifecycle transaction rechecks the persisted binding", func(t *testing.T) {
		wrongDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_checkout_wrong_")
		initializePGVectorPhysicalDatabaseForTest(t, wrongDB)
		wrongInitializer := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: true, VectorDB: wrongDB,
		})
		// Ready initializes this disposable database's independent identity before
		// rejecting it against the already-persisted tenant binding.
		if err := wrongInitializer.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("initialize wrong routed database = %v", err)
		}

		wrongPhysicalExists := func(name string) bool {
			t.Helper()
			var exists bool
			if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
				return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`,
					"storage_vectors."+service.pgVectorTableName(bucket, name)).Scan(&exists)
			}); err != nil {
				t.Fatal(err)
			}
			return exists
		}

		originalPhysicalTx := service.vectorTx
		defer func() { service.vectorTx = originalPhysicalTx }()
		routeWrongFrom := func(wrongFrom int) *int {
			calls := 0
			service.vectorTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
				calls++
				if calls >= wrongFrom {
					return wrongDB.Super(ctx, fn)
				}
				return originalPhysicalTx(ctx, fn)
			}
			return &calls
		}

		createName := "checkout-create-" + suffix
		physicalNames = append(physicalNames, createName)
		createDefinition := Index{Bucket: bucket, Name: createName, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		createCalls := routeWrongFrom(2) // tx A validates correctly; create tx B is misrouted.
		if err := service.CreateIndex(t.Context(), createDefinition); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("CreateIndex() after checkout route switch = %v", err)
		}
		if *createCalls < 2 {
			t.Fatalf("CreateIndex() used %d physical transactions, want route switch fixture", *createCalls)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, createName, false, false, false)
		if wrongPhysicalExists(createName) {
			t.Fatal("misrouted CreateIndex created a physical relation before checking the binding")
		}

		captureName := "checkout-capture-" + suffix
		physicalNames = append(physicalNames, captureName)
		captureDefinition := Index{Bucket: bucket, Name: captureName, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		service.vectorTx = originalPhysicalTx
		if err := service.CreateIndex(t.Context(), captureDefinition); err != nil {
			t.Fatal(err)
		}
		captureCalls := routeWrongFrom(2) // tx A validates correctly; OID capture tx B is misrouted.
		if err := service.DeleteIndex(t.Context(), bucket, captureName); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("DeleteIndex() after capture checkout route switch = %v", err)
		}
		if *captureCalls < 2 {
			t.Fatalf("DeleteIndex() capture used %d physical transactions, want route switch fixture", *captureCalls)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, captureName, true, false, true)
		if wrongPhysicalExists(captureName) {
			t.Fatal("misrouted deletion capture created or retained an unrelated physical relation")
		}

		service.vectorTx = originalPhysicalTx
		dropCalls := routeWrongFrom(4) // intent capture lands correctly; the later DROP checkout is misrouted.
		if err := service.DeleteIndex(t.Context(), bucket, captureName); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("DeleteIndex() after DROP checkout route switch = %v", err)
		}
		if *dropCalls < 4 {
			t.Fatalf("DeleteIndex() DROP used %d physical transactions, want route switch fixture", *dropCalls)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, captureName, true, true, true)
		if wrongPhysicalExists(captureName) {
			t.Fatal("misrouted DROP touched an unrelated physical relation")
		}

		service.vectorTx = originalPhysicalTx
		if err := service.DeleteIndex(t.Context(), bucket, captureName); err != nil {
			t.Fatalf("DeleteIndex() after restoring stable routing = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, captureName, false, false, false)
	})

	t.Run("each physical data transaction rechecks the persisted binding", func(t *testing.T) {
		name := "checkout-data-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}
		if err := service.Put(t.Context(), bucket, name, []Item{
			{Key: "guarded", Data: []float64{1, 0}, Metadata: map[string]any{"source": "correct"}},
			{Key: "delete-me", Data: []float64{1, 0}, Metadata: map[string]any{"source": "correct"}},
		}); err != nil {
			t.Fatal(err)
		}

		wrongDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_data_checkout_wrong_")
		initializePGVectorPhysicalDatabaseForTest(t, wrongDB)
		wrongService := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: true, VectorDB: wrongDB,
		})
		// Auto-migration initializes a valid but independently identified database;
		// Ready must still reject its mismatch with the persisted tenant binding.
		if err := wrongService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("initialize wrong data-plane database = %v", err)
		}
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			if err := wrongService.createPGVectorPhysicalIndexTx(t.Context(), tx, definition); err != nil {
				return err
			}
			_, err := tx.Exec(t.Context(), "insert into "+wrongService.pgVectorTableIdentifier(bucket, name)+`(key,embedding,metadata) values
('guarded','[0,1]'::public.halfvec,'{"source":"wrong"}'::jsonb),
('delete-me','[0,1]'::public.halfvec,'{"source":"wrong"}'::jsonb)`)
			return err
		}); err != nil {
			t.Fatal(err)
		}

		originalPhysicalTx := service.vectorTx
		defer func() { service.vectorTx = originalPhysicalTx }()
		armRouteSwitch := func() *int {
			t.Helper()
			calls := 0
			service.vectorTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
				calls++
				if calls == 1 {
					return originalPhysicalTx(ctx, fn)
				}
				return wrongDB.Super(ctx, fn)
			}
			// Model a successful earlier checkout (Ready/GetIndex/preflight) followed
			// by a proxy routing the API's actual physical transaction elsewhere.
			if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
				return service.verifyPGVectorPhysicalDatabaseBindingTx(t.Context(), tx)
			}); err != nil {
				t.Fatal(err)
			}
			return &calls
		}
		assertRouteRejected := func(operation string, calls *int, err error) {
			t.Helper()
			if !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
				t.Fatalf("%s after checkout route switch = %v", operation, err)
			}
			if *calls < 2 {
				t.Fatalf("%s used %d physical transactions, want route switch fixture", operation, *calls)
			}
		}

		calls := armRouteSwitch()
		err := service.Put(t.Context(), bucket, name, []Item{{
			Key: "guarded", Data: []float64{0.5, 0.5}, Metadata: map[string]any{"source": "attempted"},
		}})
		assertRouteRejected("Put", calls, err)

		calls = armRouteSwitch()
		_, _, err = service.List(t.Context(), bucket, name, "", 10, 0, 0, true, true)
		assertRouteRejected("List", calls, err)

		calls = armRouteSwitch()
		_, err = service.Get(t.Context(), bucket, name, []string{"guarded"}, true, true)
		assertRouteRejected("Get", calls, err)

		calls = armRouteSwitch()
		_, _, err = service.Query(t.Context(), bucket, name, []float64{1, 0}, nil, 1, true, true)
		assertRouteRejected("Query", calls, err)

		calls = armRouteSwitch()
		err = service.Delete(t.Context(), bucket, name, []string{"delete-me"})
		assertRouteRejected("Delete", calls, err)

		service.vectorTx = originalPhysicalTx
		correctItems, err := service.Get(t.Context(), bucket, name, []string{"guarded", "delete-me"}, true, true)
		if err != nil {
			t.Fatal(err)
		}
		if len(correctItems) != 2 || correctItems[0].Metadata["source"] != "correct" || correctItems[1].Metadata["source"] != "correct" {
			t.Fatalf("correct database changed after misrouted data operations: %#v", correctItems)
		}
		var wrongSource string
		var wrongDeleteCount int
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			if err := tx.QueryRow(t.Context(), "select metadata->>'source' from "+wrongService.pgVectorTableIdentifier(bucket, name)+" where key='guarded'").Scan(&wrongSource); err != nil {
				return err
			}
			return tx.QueryRow(t.Context(), "select count(*)::int from "+wrongService.pgVectorTableIdentifier(bucket, name)+" where key='delete-me'").Scan(&wrongDeleteCount)
		}); err != nil {
			t.Fatal(err)
		}
		if wrongSource != "wrong" || wrongDeleteCount != 1 {
			t.Fatalf("wrong database changed after guarded operations: source=%q delete_count=%d", wrongSource, wrongDeleteCount)
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("physical commit acknowledgement loss adopts exact shape", func(t *testing.T) {
		name := "physical-ack-" + suffix
		physicalNames = append(physicalNames, name)
		original := service.vectorTx
		physicalCalls := 0
		service.vectorTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
			physicalCalls++
			err := original(ctx, fn)
			// The first physical transaction validates the persisted database
			// binding; the second creates the physical relation.
			if err == nil && physicalCalls == 2 {
				return errors.New("injected lost physical COMMIT acknowledgement")
			}
			return err
		}
		defer func() { service.vectorTx = original }()
		if err := service.CreateIndex(t.Context(), Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
			t.Fatalf("CreateIndex() after committed physical lost-ack = %v", err)
		}
		state, detail, err := service.inspectExternalPGVectorPhysicalIndex(t.Context(), Index{Bucket: bucket, Name: name, Dimension: 2, DistanceMetric: "cosine"})
		if err != nil || state != pgVectorPhysicalCompatible {
			t.Fatalf("landed physical state = %v detail=%q error=%v", state, detail, err)
		}
		service.vectorTx = original
		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("metadata commit acknowledgement loss is generation rechecked", func(t *testing.T) {
		name := "metadata-ack-" + suffix
		physicalNames = append(physicalNames, name)
		original := service.metadataTx
		injected := true
		service.metadataTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
			err := original(ctx, fn)
			if err == nil && injected {
				injected = false
				return errors.New("injected lost metadata COMMIT acknowledgement")
			}
			return err
		}
		defer func() { service.metadataTx = original }()
		if err := service.CreateIndex(t.Context(), Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "euclidean"}); err != nil {
			t.Fatalf("CreateIndex() after committed metadata lost-ack = %v", err)
		}
		service.metadataTx = original
		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("create and delete state machines serialize across databases", func(t *testing.T) {
		definitionFor := func(name string) Index {
			return Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		}
		original := service.metadataTx
		type pauseKey struct{}
		installPause := func(started chan<- struct{}, release <-chan struct{}) {
			var once sync.Once
			service.metadataTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
				return original(ctx, func(tx pgx.Tx) error {
					err := fn(tx)
					if err == nil && ctx.Value(pauseKey{}) == true {
						once.Do(func() {
							close(started)
							select {
							case <-release:
							case <-ctx.Done():
								err = ctx.Err()
							}
						})
					}
					return err
				})
			}
		}
		defer func() { service.metadataTx = original }()

		createName := "create-race-" + suffix
		physicalNames = append(physicalNames, createName)
		started, release := make(chan struct{}), make(chan struct{})
		installPause(started, release)
		firstResult := make(chan error, 1)
		go func() {
			firstResult <- service.CreateIndex(context.WithValue(t.Context(), pauseKey{}, true), definitionFor(createName))
		}()
		waitForSignal(t, started, "first Create transaction did not reach pre-commit pause")
		secondResult := make(chan error, 1)
		go func() { secondResult <- service.CreateIndex(t.Context(), definitionFor(createName)) }()
		select {
		case err := <-secondResult:
			t.Fatalf("second Create bypassed metadata advisory lock: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		close(release)
		if err := <-firstResult; err != nil {
			t.Fatalf("first Create = %v", err)
		}
		if err := <-secondResult; !errors.Is(err, ErrConflict) {
			t.Fatalf("serialized duplicate Create = %v, want Conflict", err)
		}
		service.metadataTx = original
		if err := service.DeleteIndex(t.Context(), bucket, createName); err != nil {
			t.Fatal(err)
		}

		deleteName := "delete-race-" + suffix
		physicalNames = append(physicalNames, deleteName)
		if err := service.CreateIndex(t.Context(), definitionFor(deleteName)); err != nil {
			t.Fatal(err)
		}
		started, release = make(chan struct{}), make(chan struct{})
		installPause(started, release)
		deleteResult := make(chan error, 1)
		go func() {
			deleteResult <- service.DeleteIndex(context.WithValue(t.Context(), pauseKey{}, true), bucket, deleteName)
		}()
		waitForSignal(t, started, "Delete transaction did not reach pre-commit pause")
		recreateResult := make(chan error, 1)
		go func() { recreateResult <- service.CreateIndex(t.Context(), definitionFor(deleteName)) }()
		select {
		case err := <-recreateResult:
			t.Fatalf("Create bypassed in-flight Delete metadata advisory lock: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		close(release)
		if err := <-deleteResult; err != nil {
			t.Fatalf("Delete = %v", err)
		}
		if err := <-recreateResult; err != nil {
			t.Fatalf("Create after serialized Delete = %v", err)
		}
		service.metadataTx = original
		if err := service.DeleteIndex(t.Context(), bucket, deleteName); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("physical drop crash is recovered by the next request", func(t *testing.T) {
		name := "delete-crash-request-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}
		crashErr := errors.New("injected process exit after physical DROP")
		injected := true
		service.pgVectorDeleteCheckpoint = func(stage string) error {
			if stage == pgVectorDeleteAfterPhysicalDrop && injected {
				injected = false
				return crashErr
			}
			return nil
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, crashErr) {
			t.Fatalf("DeleteIndex() crash injection = %v, want %v", err, crashErr)
		}
		service.pgVectorDeleteCheckpoint = nil
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, false)
		if _, err := service.GetIndex(t.Context(), bucket, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetIndex() recovery = %v, want NotFound", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, false, false, false)
	})

	t.Run("physical drop crash is recovered during readiness", func(t *testing.T) {
		name := "delete-crash-ready-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "euclidean"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}
		crashErr := errors.New("injected restart after physical DROP")
		service.pgVectorDeleteCheckpoint = func(stage string) error {
			if stage == pgVectorDeleteAfterPhysicalDrop {
				return crashErr
			}
			return nil
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, crashErr) {
			t.Fatalf("DeleteIndex() restart injection = %v, want %v", err, crashErr)
		}
		service.pgVectorDeleteCheckpoint = nil
		restarted := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: true, VectorDB: physicalDB,
		})
		if err := restarted.Ready(t.Context()); err != nil {
			t.Fatalf("Ready() recover deletion saga: %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, false, false, false)
	})

	t.Run("deletion intent is fenced to the physical database identity", func(t *testing.T) {
		name := "delete-database-fence-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}

		crashErr := errors.New("injected exit after physical DROP for database identity fixture")
		service.pgVectorDeleteCheckpoint = func(stage string) error {
			if stage == pgVectorDeleteAfterPhysicalDrop {
				return crashErr
			}
			return nil
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, crashErr) {
			t.Fatalf("DeleteIndex() identity fixture = %v, want %v", err, crashErr)
		}
		service.pgVectorDeleteCheckpoint = nil
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, false)

		var physicalDatabaseID, physicalDatabaseName, intentDatabaseID, intentDatabaseName string
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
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
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select physical_database_id::text,physical_database_name
from storage.vector_index_deletions
where tenant_id=$1 and bucket_id=$2 and index_name=$3`, service.tenantID, bucket, name).Scan(&intentDatabaseID, &intentDatabaseName)
		}); err != nil {
			t.Fatal(err)
		}
		if intentDatabaseID != physicalDatabaseID || intentDatabaseName != physicalDatabaseName {
			t.Fatalf("deletion intent physical database = %q/%q, want %q/%q",
				intentDatabaseID, intentDatabaseName, physicalDatabaseID, physicalDatabaseName)
		}

		blankDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_blank_")
		if err := blankDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
create extension if not exists vector with schema public;
create schema storage_vectors;
revoke create on schema storage_vectors from public`)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		blankService := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: false, VectorDB: blankDB,
		})
		if err := blankService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity is missing") {
			t.Fatalf("Ready() against physical database without identity = %v", err)
		}

		originalVectorDB, originalVectorTx := service.vectorDB, service.vectorTx
		restorePhysicalDatabase := func() {
			service.vectorDB = originalVectorDB
			service.vectorTx = originalVectorTx
		}
		defer restorePhysicalDatabase()
		service.vectorDB, service.vectorTx = blankDB, blankDB.Super
		if _, err := service.GetIndex(t.Context(), bucket, name); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "identity is missing") {
			t.Fatalf("GetIndex() recovery against physical database without identity = %v", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, false)

		wrongDB := openTemporaryPGVectorDatabase(t, maintenanceURL, "vector_wrong_")
		initializePGVectorPhysicalDatabaseForTest(t, wrongDB)
		wrongService := NewWithOptions(metadataDB, Options{
			Backend: BackendPGVector, TenantID: "single-tenant",
			MaxBuckets: 10, MaxIndexes: 10, LimitsConfigured: true,
			StoreMigrations: true, VectorDB: wrongDB,
		})
		// Auto-migration initializes a distinct stable identity, then startup
		// recovery must reject the existing intent instead of treating an empty
		// wrong database as proof that the original relation was deleted.
		if err := wrongService.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("Ready() against differently initialized physical database = %v", err)
		}

		wrongTable := wrongService.pgVectorTableIdentifier(bucket, name)
		var wrongDatabaseID string
		var wrongOID int64
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			var err error
			wrongDatabaseID, err = pgVectorPhysicalDatabaseIdentityTx(t.Context(), tx)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(t.Context(), "create table "+wrongTable+" (key text primary key)"); err != nil {
				return err
			}
			return tx.QueryRow(t.Context(), `select c.oid::bigint
from pg_class c join pg_namespace n on n.oid=c.relnamespace
where n.nspname='storage_vectors' and c.relname=$1`, wrongService.pgVectorTableName(bucket, name)).Scan(&wrongOID)
		}); err != nil {
			t.Fatal(err)
		}
		if wrongDatabaseID == physicalDatabaseID {
			t.Fatalf("independently initialized physical databases share identity %q", wrongDatabaseID)
		}
		// Construct the otherwise possible cross-database OID coincidence. The
		// database UUID, not the OID, must remain the decisive first fence.
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `update storage.vector_index_deletions
set physical_relation_oid=$4
where tenant_id=$1 and bucket_id=$2 and index_name=$3`, service.tenantID, bucket, name, wrongOID)
			return err
		}); err != nil {
			t.Fatal(err)
		}

		service.vectorDB, service.vectorTx = wrongDB, wrongDB.Super
		if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("Ready() with coincident OID in wrong physical database = %v", err)
		}
		var wrongTableStillPresent bool
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`,
				"storage_vectors."+wrongService.pgVectorTableName(bucket, name)).Scan(&wrongTableStillPresent)
		}); err != nil {
			t.Fatal(err)
		}
		if !wrongTableStillPresent {
			t.Fatal("recovery dropped a coincident-OID relation from the wrong physical database")
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, false)

		// A database clone copies the singleton row and therefore its UUID. The
		// separately persisted current_database() value is the second fence.
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `update storage_vectors.go_storage_database_identity set id=$1 where singleton`, physicalDatabaseID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "persisted tenant binding") {
			t.Fatalf("Ready() against cloned UUID under a different database name = %v", err)
		}
		if err := wrongDB.Super(t.Context(), func(tx pgx.Tx) error {
			return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`,
				"storage_vectors."+wrongService.pgVectorTableName(bucket, name)).Scan(&wrongTableStillPresent)
		}); err != nil {
			t.Fatal(err)
		}
		if !wrongTableStillPresent {
			t.Fatal("recovery dropped a coincident-OID relation from a cloned physical database")
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, false)

		restorePhysicalDatabase()
		if _, err := service.GetIndex(t.Context(), bucket, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetIndex() after restoring intended physical database = %v, want NotFound", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, false, false, false)
	})

	t.Run("stale deletion intent refuses a recreated physical generation", func(t *testing.T) {
		name := "delete-oid-fence-" + suffix
		physicalNames = append(physicalNames, name)
		definition := Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		if err := service.CreateIndex(t.Context(), definition); err != nil {
			t.Fatal(err)
		}
		crashErr := errors.New("injected exit before deletion finalize")
		service.pgVectorDeleteCheckpoint = func(stage string) error {
			if stage == pgVectorDeleteAfterPhysicalDrop {
				return crashErr
			}
			return nil
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); !errors.Is(err, crashErr) {
			t.Fatalf("DeleteIndex() OID fence fixture = %v", err)
		}
		service.pgVectorDeleteCheckpoint = nil
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "create table "+service.pgVectorTableIdentifier(bucket, name)+" (key text primary key)")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := service.GetIndex(t.Context(), bucket, name); !errors.Is(err, ErrProviderFailure) {
			t.Fatalf("GetIndex() with changed physical OID = %v, want provider failure", err)
		}
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, name, true, true, true)
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "drop table "+service.pgVectorTableIdentifier(bucket, name))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := service.GetIndex(t.Context(), bucket, name); !errors.Is(err, ErrNotFound) {
			t.Fatalf("GetIndex() after removing changed generation = %v, want NotFound", err)
		}
	})

	t.Run("delete commit acknowledgement losses are rechecked", func(t *testing.T) {
		definitionFor := func(name string) Index {
			return Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}
		}

		intentName := "delete-intent-ack-" + suffix
		physicalNames = append(physicalNames, intentName)
		if err := service.CreateIndex(t.Context(), definitionFor(intentName)); err != nil {
			t.Fatal(err)
		}
		originalMetadata := service.metadataTx
		metadataCalls := 0
		service.metadataTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
			metadataCalls++
			err := originalMetadata(ctx, fn)
			if err == nil && metadataCalls == 1 {
				return errors.New("injected deletion intent COMMIT acknowledgement loss")
			}
			return err
		}
		if err := service.DeleteIndex(t.Context(), bucket, intentName); err != nil {
			t.Fatalf("DeleteIndex() intent commit lost-ack = %v", err)
		}
		service.metadataTx = originalMetadata
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, intentName, false, false, false)

		dropName := "delete-drop-ack-" + suffix
		physicalNames = append(physicalNames, dropName)
		if err := service.CreateIndex(t.Context(), definitionFor(dropName)); err != nil {
			t.Fatal(err)
		}
		originalPhysical := service.vectorTx
		physicalCalls := 0
		service.vectorTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
			physicalCalls++
			err := originalPhysical(ctx, fn)
			// Intent recording validates the binding and captures the OID (two
			// transactions); reconciliation validates again before DROP.
			if err == nil && physicalCalls == 4 {
				return errors.New("injected physical DROP COMMIT acknowledgement loss")
			}
			return err
		}
		if err := service.DeleteIndex(t.Context(), bucket, dropName); err != nil {
			t.Fatalf("DeleteIndex() physical drop lost-ack = %v", err)
		}
		service.vectorTx = originalPhysical
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, dropName, false, false, false)

		finalizeName := "delete-finalize-ack-" + suffix
		physicalNames = append(physicalNames, finalizeName)
		if err := service.CreateIndex(t.Context(), definitionFor(finalizeName)); err != nil {
			t.Fatal(err)
		}
		metadataCalls = 0
		service.metadataTx = func(ctx context.Context, fn func(pgx.Tx) error) error {
			metadataCalls++
			err := originalMetadata(ctx, fn)
			if err == nil && metadataCalls == 2 {
				return errors.New("injected deletion finalize COMMIT acknowledgement loss")
			}
			return err
		}
		if err := service.DeleteIndex(t.Context(), bucket, finalizeName); err != nil {
			t.Fatalf("DeleteIndex() finalize commit lost-ack = %v", err)
		}
		service.metadataTx = originalMetadata
		assertPGVectorDeletionState(t, metadataDB, physicalDB, service, bucket, finalizeName, false, false, false)
	})

	t.Run("readiness ignores another tenant deletion intent", func(t *testing.T) {
		foreignIndex := "foreign-" + suffix
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `
insert into storage.vector_index_deletions(
  tenant_id,bucket_id,index_name,index_id,physical_table_name,
  physical_database_id,physical_database_name
) values('another-tenant',$1,$2,$3,$4,$5,$6)`, bucket, foreignIndex, uuid.NewString(), "vector_foreign_generation", uuid.New(), DedicatedDatabaseName)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := service.Ready(t.Context()); err != nil {
			t.Fatalf("Ready() with foreign tenant intent: %v", err)
		}
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			var count int
			if err := tx.QueryRow(t.Context(), `select count(*) from storage.vector_index_deletions where tenant_id='another-tenant' and bucket_id=$1 and index_name=$2`, bucket, foreignIndex).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return errors.New("foreign tenant deletion intent was mutated")
			}
			_, err := tx.Exec(t.Context(), `delete from storage.vector_index_deletions where tenant_id='another-tenant' and bucket_id=$1 and index_name=$2`, bucket, foreignIndex)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("incompatible physical relation retains logical diagnostic fence", func(t *testing.T) {
		name := "bad-shape-" + suffix
		physicalNames = append(physicalNames, name)
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "create table "+service.pgVectorTableIdentifier(bucket, name)+" (key text primary key)")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		err := service.CreateIndex(t.Context(), Index{Bucket: bucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"})
		if !errors.Is(err, ErrProviderFailure) {
			t.Fatalf("CreateIndex() incompatible shape = %v, want provider failure", err)
		}
		if _, err := service.GetIndex(t.Context(), bucket, name); err != nil {
			t.Fatalf("logical diagnostic generation was removed: %v", err)
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("native-created physical index is readable by Go", func(t *testing.T) {
		name := "native-fixture-" + suffix
		physicalNames = append(physicalNames, name)
		physicalTable := nativeFixturePGVectorTableName("single-tenant", bucket, name)
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `insert into storage.vector_indexes(bucket_id,name,data_type,dimension,distance_metric) values($1,$2,'float32',2,'cosine')`, bucket, name)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			table := pgx.Identifier{"storage_vectors", physicalTable}.Sanitize()
			index := pgx.Identifier{physicalTable + "_hnsw"}.Sanitize()
			if _, err := tx.Exec(t.Context(), "create table "+table+" (key text primary key, embedding public.halfvec(2) not null, metadata jsonb not null default '{}'::jsonb)"); err != nil {
				return err
			}
			if _, err := tx.Exec(t.Context(), "create index "+index+" on "+table+" using hnsw (embedding public.halfvec_cosine_ops)"); err != nil {
				return err
			}
			_, err := tx.Exec(t.Context(), "insert into "+table+"(key,embedding,metadata) values('native','[1,0]'::public.halfvec,'{\"source\":\"native\"}'::jsonb)")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		items, err := service.Get(t.Context(), bucket, name, []string{"native"}, true, true)
		if err != nil || len(items) != 1 || items[0].Key != "native" || items[0].Metadata["source"] != "native" {
			t.Fatalf("Get(native-created) = %#v, %v", items, err)
		}
		if err := service.DeleteIndex(t.Context(), bucket, name); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("legacy Go physical identifier fails readiness closed", func(t *testing.T) {
		name := "legacy-" + suffix
		legacy := legacyPGVectorTableName(bucket, name)
		legacyTables = append(legacyTables, legacy)
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `insert into storage.vector_indexes(bucket_id,name,data_type,dimension,distance_metric) values($1,$2,'float32',2,'cosine')`, bucket, name)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "create table "+pgx.Identifier{"storage_vectors", legacy}.Sanitize()+" (key text primary key)")
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "legacy Go pgvector table") {
			t.Fatalf("Ready() legacy table error = %v", err)
		}
		if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), `delete from storage.vector_indexes where bucket_id=$1 and name=$2`, bucket, name)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
			_, err := tx.Exec(t.Context(), "drop table "+pgx.Identifier{"storage_vectors", legacy}.Sanitize())
			return err
		}); err != nil {
			t.Fatal(err)
		}
	})

	if err := service.Put(t.Context(), bucket, indexName, []Item{{Key: "one", Data: []float64{1, 0}, Metadata: map[string]any{"scope": "public"}}}); err != nil {
		t.Fatal(err)
	}
	items, metric, err := service.Query(t.Context(), bucket, indexName, []float64{1, 0}, map[string]any{"scope": "public"}, 1, true, true)
	if err != nil || metric != "cosine" || len(items) != 1 || items[0].Key != "one" || items[0].Distance == nil {
		t.Fatalf("dedicated Query = items:%#v metric:%q error:%v", items, metric, err)
	}
	if err := service.DeleteIndex(t.Context(), bucket, indexName); err != nil {
		t.Fatal(err)
	}
	if err := service.DeleteBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
}

// nativeFixturePGVectorTableName intentionally mirrors the TypeScript adapter
// fixture rather than calling the production Go naming helper. The adapter
// hashes BucketScopedSingleShard("pgvector__"+bucket) and tenant-qualified
// index name before truncating SHA-256 to 24 hexadecimal characters.
func nativeFixturePGVectorTableName(tenantID, bucket, index string) string {
	digest := sha256.Sum256([]byte("pgvector__" + bucket + "\x00" + tenantID + "-" + index))
	return "vector_" + hex.EncodeToString(digest[:12])
}

func waitForSignal(t *testing.T, signal <-chan struct{}, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal(message)
	}
}

func assertPGVectorDeletionState(
	t *testing.T,
	metadataDB, physicalDB *database.Pool,
	service *Service,
	bucket, index string,
	wantLogical, wantIntent, wantPhysical bool,
) {
	t.Helper()
	var logical, intent int
	if err := metadataDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select
  (select count(*)::int from storage.vector_indexes where bucket_id=$1 and name=$2),
  (select count(*)::int from storage.vector_index_deletions where tenant_id=$3 and bucket_id=$1 and index_name=$2)`,
			bucket, index, service.tenantID).Scan(&logical, &intent)
	}); err != nil {
		t.Fatal(err)
	}
	var physical bool
	if err := physicalDB.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select to_regclass($1) is not null`,
			"storage_vectors."+service.pgVectorTableName(bucket, index)).Scan(&physical)
	}); err != nil {
		t.Fatal(err)
	}
	if (logical == 1) != wantLogical || (intent == 1) != wantIntent || physical != wantPhysical {
		t.Fatalf("delete state logical=%d intent=%d physical=%t, want %t/%t/%t",
			logical, intent, physical, wantLogical, wantIntent, wantPhysical)
	}
}

func openTemporaryPGVectorDatabase(t *testing.T, maintenanceURL, prefix string) *database.Pool {
	t.Helper()
	databaseName := prefix + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	parsed, err := url.Parse(maintenanceURL)
	if err != nil {
		t.Fatal(err)
	}
	parsed.Path = "/" + databaseName
	parsed.RawPath = ""

	admin, err := pgx.Connect(t.Context(), maintenanceURL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(t.Context(), "create database "+pgx.Identifier{databaseName}.Sanitize()); err != nil {
		_ = admin.Close(context.Background())
		t.Fatal(err)
	}
	if err := admin.Close(t.Context()); err != nil {
		t.Fatal(err)
	}

	pool, err := database.Open(t.Context(), parsed.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		admin, err := pgx.Connect(cleanupCtx, maintenanceURL)
		if err != nil {
			return
		}
		defer admin.Close(context.Background())
		_, _ = admin.Exec(cleanupCtx, "drop database "+pgx.Identifier{databaseName}.Sanitize()+" with (force)")
	})
	return pool
}

func initializePGVectorPhysicalDatabaseForTest(t *testing.T, pool *database.Pool) {
	t.Helper()
	if err := pool.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `
create extension if not exists vector with schema public;
create schema if not exists storage_vectors;
revoke create on schema storage_vectors from public;
create table if not exists storage_vectors.go_storage_database_identity (
  singleton boolean not null default true,
  id uuid not null,
  created_at timestamptz not null default now(),
  primary key(singleton),
  check(singleton)
)`); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `
insert into storage_vectors.go_storage_database_identity(singleton,id)
values(true,$1) on conflict(singleton) do nothing`, uuid.NewString()); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `revoke all on storage_vectors.go_storage_database_identity from public`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}
