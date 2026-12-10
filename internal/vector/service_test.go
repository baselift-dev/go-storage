package vector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestNativeCompatibleVectorLimits(t *testing.T) {
	if maxResourceListResults != 500 {
		t.Fatalf("vector resource list default/maximum = %d, want 500", maxResourceListResults)
	}
	if got := escapeLike(`prefix_%\tail`); got != `prefix\_\%\\tail` {
		t.Fatalf("escaped vector list prefix = %q", got)
	}
	if service := New(nil); service.maxBuckets != defaultMaxBuckets || service.maxIndexes != defaultMaxIndexes {
		t.Fatalf("default vector limits = %d buckets / %d indexes", service.maxBuckets, service.maxIndexes)
	}
	if service := New(nil, 3, 4); service.maxBuckets != 3 || service.maxIndexes != 4 {
		t.Fatalf("configured vector limits = %d buckets / %d indexes", service.maxBuckets, service.maxIndexes)
	}
	if service := New(nil, 0, 0); service.maxBuckets != 0 || service.maxIndexes != 0 {
		t.Fatalf("zero vector limits = %d buckets / %d indexes", service.maxBuckets, service.maxIndexes)
	}
	index := Index{Dimension: 2, DistanceMetric: "cosine"}

	if err := validate(index, Item{Key: "valid", Data: []float64{1, 0}}); err != nil {
		t.Fatalf("valid vector rejected: %v", err)
	}
	for name, item := range map[string]Item{
		"empty key":       {Data: []float64{1, 0}},
		"long key":        {Key: strings.Repeat("k", 1_025), Data: []float64{1, 0}},
		"wrong dimension": {Key: "wrong", Data: []float64{1}},
		"zero cosine":     {Key: "zero", Data: []float64{0, 0}},
		"not finite":      {Key: "nan", Data: []float64{math.NaN(), 1}},
		"not float32":     {Key: "huge", Data: []float64{math.MaxFloat64, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			if !errors.Is(validate(index, item), ErrInvalid) {
				t.Fatalf("validate(%s) did not return ErrInvalid", name)
			}
		})
	}

	service := New(nil)
	if err := service.validateIndex(Index{Bucket: "bucket", Name: "index", DataType: "float32", Dimension: maxVectorDimensions, DistanceMetric: "cosine"}); err != nil {
		t.Fatalf("JSONB 4096-dimensional capability rejected: %v", err)
	}
	pgService := NewWithOptions(nil, Options{Backend: BackendPGVector})
	if err := pgService.validateIndex(Index{Bucket: "bucket", Name: "index", DataType: "float32", Dimension: maxPGVectorDimensions + 1, DistanceMetric: "cosine"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("pgvector dimension capability error = %v", err)
	}
	if err := service.validateIndex(Index{Bucket: "bucket", Name: "index", DataType: "float32", Dimension: maxVectorDimensions + 1, DistanceMetric: "cosine"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("CreateIndex() dimension error = %v", err)
	}
	for _, name := range []string{"ab", "Uppercase", "-leading", "trailing-", strings.Repeat("a", 46)} {
		if err := service.validateIndex(Index{Bucket: "bucket", Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid index name %q error = %v", name, err)
		}
	}
	if err := service.validateIndex(Index{Bucket: "bucket", Name: "idx.ok-1", DataType: "float32", Dimension: 2, DistanceMetric: "cosine", NonFilterable: []string{"secret"}}); err != nil {
		t.Fatalf("valid index contract rejected: %v", err)
	}
	for _, keys := range [][]string{{}, {""}, {"same", "same"}, make([]string, 11)} {
		if err := service.validateIndex(Index{Bucket: "bucket", Name: "index", DataType: "float32", Dimension: 2, DistanceMetric: "cosine", NonFilterable: keys}); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid non-filterable keys %#v error = %v", keys, err)
		}
	}
	if err := service.Put(t.Context(), "bucket", "index", make([]Item, maxPutVectors+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Put() oversized batch error = %v", err)
	}
	if err := service.Put(t.Context(), "bucket", "index", []Item{{Key: "duplicate"}, {Key: "duplicate"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Put() duplicate-key error = %v", err)
	}
	if validKeys([]string{""}, 100) || validKeys([]string{strings.Repeat("k", 1_025)}, 100) {
		t.Fatal("validKeys accepted a key outside the native 1..1024 byte range")
	}
	if _, _, err := service.List(t.Context(), "bucket", "index", "", 1, maxSegmentCount+1, 0, false, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("List() segment-count error = %v", err)
	}
	if _, _, err := service.List(t.Context(), "bucket", "index", "", -1, 0, 0, false, false); !errors.Is(err, ErrInvalid) {
		t.Fatalf("List() negative-max-results error = %v", err)
	}
	filter := map[string]any{"$and": []any{map[string]any{"public": true}, map[string]any{"secret": "value"}}}
	if !filterUsesNonFilterableKey(filter, []string{"secret"}) {
		t.Fatal("nested filter was allowed to reference non-filterable metadata")
	}
}

func TestPGVectorVersionAndPhysicalName(t *testing.T) {
	for version, want := range map[string]bool{"0.6.2": false, "0.7.0": true, "0.8.6": true, "1.0.0": true, "invalid": false} {
		if got := versionAtLeast(version, 0, 7); got != want {
			t.Fatalf("versionAtLeast(%q)=%t, want %t", version, got, want)
		}
	}
	first := pgVectorTableName("tenant", "bucket", "index")
	if first != "vector_cd49662e32f8061538765790" || first != pgVectorTableName("tenant", "bucket", "index") || first == pgVectorTableName("tenant", "bucket", "other") || len(first) != len("vector_")+24 {
		t.Fatalf("physical table names are not stable and isolated: %q", first)
	}
	if first == legacyPGVectorTableName("bucket", "index") {
		t.Fatal("native pgvector physical identifier silently reused the legacy Go hash input")
	}
	if vectorResourceKind != "vector" || vectorResourceID("bucket-1", "index-1") != "vector::bucket-1::index-1" {
		t.Fatalf("native shard resource identity = kind %q id %q", vectorResourceKind, vectorResourceID("bucket-1", "index-1"))
	}
}

func TestPGVectorHNSWEfSearchKeepsRecallFloor(t *testing.T) {
	for _, test := range []struct {
		topK int
		want int
	}{
		{topK: 1, want: defaultPGVectorHNSWEfSearch},
		{topK: 10, want: defaultPGVectorHNSWEfSearch},
		{topK: defaultPGVectorHNSWEfSearch, want: defaultPGVectorHNSWEfSearch},
		{topK: defaultPGVectorHNSWEfSearch + 1, want: defaultPGVectorHNSWEfSearch + 1},
	} {
		if got := pgVectorHNSWEfSearch(test.topK); got != test.want {
			t.Fatalf("pgVectorHNSWEfSearch(%d) = %d, want %d", test.topK, got, test.want)
		}
	}
}

func TestVectorItemProjection(t *testing.T) {
	tests := []struct {
		name            string
		dataExpression  string
		includeData     bool
		includeMetadata bool
		want            string
	}{
		{name: "keys only", dataExpression: "data", want: "key"},
		{name: "JSONB data", dataExpression: "data", includeData: true, want: "key,data"},
		{name: "metadata only", dataExpression: "data", includeMetadata: true, want: "key,metadata"},
		{name: "all JSONB columns", dataExpression: "data", includeData: true, includeMetadata: true, want: "key,data,metadata"},
		{name: "all pgvector columns", dataExpression: "embedding::text", includeData: true, includeMetadata: true, want: "key,embedding::text,metadata"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := vectorItemProjection(test.dataExpression, test.includeData, test.includeMetadata); got != test.want {
				t.Fatalf("vectorItemProjection() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestS3VectorProviderFailsClosed(t *testing.T) {
	service := NewWithOptions(nil, Options{Backend: BackendS3})
	if err := service.CreateBucket(t.Context(), "bucket"); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("S3 provider operation error = %v", err)
	}
	if err := service.Ready(t.Context()); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("S3 provider readiness error = %v", err)
	}
}

func TestS3TargetUsesNativePhysicalNames(t *testing.T) {
	service := NewWithOptions(nil, Options{
		Backend:   BackendS3,
		TenantID:  "tenant-ref",
		S3Buckets: []string{" physical-vector-bucket ", "unused-bucket"},
		S3Store:   noopS3Store{},
	})
	bucket, index, err := service.s3Target("logical-index")
	if err != nil || bucket != "physical-vector-bucket" || index != "tenant-ref-logical-index" {
		t.Fatalf("s3Target() = (%q, %q, %v)", bucket, index, err)
	}
}

func TestS3MultitenantRequiresExplicitCoordinationDatabase(t *testing.T) {
	service := NewWithOptions(nil, Options{
		Backend:     BackendS3,
		TenantID:    "tenant-ref",
		S3Buckets:   []string{"physical-vector-bucket"},
		S3Store:     noopS3Store{},
		MultiTenant: true,
	})
	err := service.checkS3Configuration()
	if !errors.Is(err, ErrBackendUnavailable) || !strings.Contains(err.Error(), "coordination database") {
		t.Fatalf("missing multitenant coordination database error = %v", err)
	}
}

func TestPGVectorQueryProjectionHonorsReturnDistance(t *testing.T) {
	if got := pgVectorQueryProjection("<=>", false, false); got != "key" {
		t.Fatalf("keys-only projection = %q", got)
	}
	if got := pgVectorQueryProjection("<=>", true, false); got != "key,metadata" {
		t.Fatalf("metadata-only projection = %q", got)
	}
	if got := pgVectorQueryProjection("<->", false, true); got != "key,(embedding <-> $1::public.halfvec)::double precision as distance" {
		t.Fatalf("distance projection = %q", got)
	}
}

func TestPGVectorOrderedANNQueryUsesBoundedStableSort(t *testing.T) {
	tests := []struct {
		name            string
		includeMetadata bool
		includeDistance bool
		wantCandidate   string
		wantResult      string
	}{
		{
			name:          "keys only response still orders by computed distance",
			wantCandidate: "select key,(embedding <=> $1::public.halfvec)::double precision as distance",
			wantResult:    "select key from nearest order by distance,key",
		},
		{
			name:            "metadata without response distance",
			includeMetadata: true,
			wantCandidate:   "select key,metadata,(embedding <=> $1::public.halfvec)::double precision as distance",
			wantResult:      "select key,metadata from nearest order by distance,key",
		},
		{
			name:            "metadata and response distance",
			includeMetadata: true,
			includeDistance: true,
			wantCandidate:   "select key,metadata,(embedding <=> $1::public.halfvec)::double precision as distance",
			wantResult:      "select key,metadata,distance from nearest order by distance,key",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			query := pgVectorOrderedANNQuery(`"storage_vectors"."vectors"`, "true", "<=>", "$2", test.includeMetadata, test.includeDistance)
			if !strings.Contains(query, "with nearest as materialized") ||
				!strings.Contains(query, test.wantCandidate) ||
				!strings.Contains(query, "order by embedding <=> $1::public.halfvec limit $2") ||
				!strings.Contains(query, test.wantResult) {
				t.Fatalf("pgVectorOrderedANNQuery() = %q", query)
			}
		})
	}
}

func TestPGVectorUndefinedTableMapsToNotFound(t *testing.T) {
	upstream := &pgconn.PgError{Code: "42P01", Message: `relation "storage_vectors.index" does not exist`}
	mapped := normalizePGVectorError(upstream, "logical-index")
	if !errors.Is(mapped, ErrNotFound) || mapped.Error() != `resource "logical-index" not found` {
		t.Fatalf("42P01 mapping = %T %v", mapped, mapped)
	}
	other := &pgconn.PgError{Code: "40001", Message: "serialization failure"}
	if normalizePGVectorError(other, "logical-index") != other {
		t.Fatal("non-42P01 PostgreSQL error was replaced")
	}
}

func TestMetadataLimits(t *testing.T) {
	filterableIndex := Index{}
	if err := validateMetadata(filterableIndex, metadataWithSize(t, "boundary", maxFilterableMetadataBytes)); err != nil {
		t.Fatalf("exact filterable metadata boundary rejected: %v", err)
	}
	if err := validateMetadata(filterableIndex, metadataWithSize(t, "boundary", maxFilterableMetadataBytes+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized filterable metadata error = %v", err)
	}

	nonFilterableIndex := Index{NonFilterable: []string{"large"}}
	if err := validateMetadata(nonFilterableIndex, metadataWithSize(t, "large", maxTotalMetadataBytes)); err != nil {
		t.Fatalf("exact total metadata boundary rejected: %v", err)
	}
	if err := validateMetadata(nonFilterableIndex, metadataWithSize(t, "large", maxTotalMetadataBytes+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized total metadata error = %v", err)
	}

	fifty := make(map[string]any, maxMetadataKeys)
	for i := 0; i < maxMetadataKeys; i++ {
		fifty[string(rune('a'+i))] = true
	}
	allNonFilterable := make([]string, 0, len(fifty))
	for key := range fifty {
		allNonFilterable = append(allNonFilterable, key)
	}
	if err := validateMetadata(Index{NonFilterable: allNonFilterable}, fifty); err != nil {
		t.Fatalf("50 metadata keys rejected: %v", err)
	}
	fifty["overflow"] = true
	if err := validateMetadata(Index{NonFilterable: append(allNonFilterable, "overflow")}, fifty); !errors.Is(err, ErrInvalid) {
		t.Fatalf("51 metadata keys error = %v", err)
	}

	for name, metadata := range map[string]map[string]any{
		"nested object": {"bad": map[string]any{"nested": true}},
		"null":          {"bad": nil},
		"nested array":  {"bad": []any{[]any{"nested"}}},
		"infinite":      {"bad": math.Inf(1)},
	} {
		t.Run(name, func(t *testing.T) {
			if !errors.Is(validateMetadata(Index{}, metadata), ErrInvalid) {
				t.Fatalf("validateMetadata(%s) did not return ErrInvalid", name)
			}
		})
	}
	if err := validateMetadata(Index{}, map[string]any{"array": []float64{1, 2}, "text": "ok", "flag": true}); err != nil {
		t.Fatalf("primitive metadata values rejected: %v", err)
	}
}

func TestNativeCompatibleQueryFilterOperators(t *testing.T) {
	metadata := map[string]any{
		"name":    "alpha",
		"score":   float64(10),
		"enabled": true,
		"tags":    []any{"red", "blue"},
	}
	tests := []struct {
		name   string
		filter map[string]any
		want   bool
	}{
		{"primitive equality", map[string]any{"name": "alpha"}, true},
		{"eq", map[string]any{"name": map[string]any{"$eq": "alpha"}}, true},
		{"ne", map[string]any{"name": map[string]any{"$ne": "beta"}}, true},
		{"gt", map[string]any{"score": map[string]any{"$gt": float64(9)}}, true},
		{"gte", map[string]any{"score": map[string]any{"$gte": float64(10)}}, true},
		{"lt", map[string]any{"score": map[string]any{"$lt": float64(11)}}, true},
		{"lte", map[string]any{"score": map[string]any{"$lte": float64(10)}}, true},
		{"in scalar", map[string]any{"name": map[string]any{"$in": []any{"beta", "alpha"}}}, true},
		{"in array", map[string]any{"tags": map[string]any{"$in": []any{"green", "blue"}}}, true},
		{"nin", map[string]any{"tags": map[string]any{"$nin": []any{"green", "yellow"}}}, true},
		{"exists", map[string]any{"enabled": map[string]any{"$exists": true}}, true},
		{"not exists", map[string]any{"missing": map[string]any{"$exists": false}}, true},
		{"and", map[string]any{"$and": []any{map[string]any{"enabled": true}, map[string]any{"score": map[string]any{"$gte": float64(10)}}}}, true},
		{"or", map[string]any{"$or": []any{map[string]any{"name": "missing"}, map[string]any{"enabled": true}}}, true},
		{"comparison false", map[string]any{"score": map[string]any{"$lt": float64(10)}}, false},
		{"missing ne does not match", map[string]any{"missing": map[string]any{"$ne": "x"}}, false},
		{"nin false", map[string]any{"tags": map[string]any{"$nin": []any{"blue"}}}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := matches(metadata, test.filter)
			if err != nil {
				t.Fatalf("matches() error = %v", err)
			}
			if got != test.want {
				t.Fatalf("matches() = %t, want %t", got, test.want)
			}
		})
	}

	invalid := []map[string]any{
		{},
		{"$and": []any{}},
		{"$or": []any{"not-an-object"}},
		{"$and": []any{map[string]any{"name": "alpha"}}, "name": "alpha"},
		{"$unknown": []any{}},
		{"name": map[string]any{}},
		{"name": map[string]any{"$unknown": "alpha"}},
		{"score": map[string]any{"$gt": "10"}},
		{"name": map[string]any{"$in": []any{}}},
		{"name": map[string]any{"$exists": "yes"}},
	}
	for i, filter := range invalid {
		if err := validateQueryFilter(filter); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid filter %d error = %v", i, err)
		}
	}
}

func TestNumericFilterTextMatchesJavaScriptNumberString(t *testing.T) {
	canonical := []struct {
		input json.Number
		want  string
	}{
		{input: "1e3", want: "1000"},
		{input: "-0", want: "0"},
		{input: "1e-6", want: "0.000001"},
		{input: "1e-7", want: "1e-7"},
		{input: "1e20", want: "100000000000000000000"},
		{input: "1e21", want: "1e+21"},
		{input: "9007199254740991", want: "9007199254740991"},
		{input: "9007199254740993", want: "9007199254740992"},
		{input: "9007199254740995", want: "9007199254740996"},
		{input: "1000000000000000128", want: "1000000000000000100"},
		{input: "18446744073709551615", want: "18446744073709552000"},
		{input: "5e-324", want: "5e-324"},
	}
	for _, test := range canonical {
		if got := primitiveText(test.input); got != test.want {
			t.Errorf("primitiveText(%q) = %q, want JavaScript String(Number) %q", test.input, got, test.want)
		}
	}
	if got := primitiveText("1e3"); got != "1e3" {
		t.Fatalf("numeric-looking string was canonicalized to %q", got)
	}

	metadata := map[string]any{
		"scientific":   json.Number("1000"),
		"negativeZero": json.Number("0"),
		"rounded":      json.Number("9007199254740992"),
		"array":        []any{json.Number("1000"), json.Number("0")},
		"text":         "1000",
	}
	filters := []struct {
		name   string
		filter map[string]any
		want   bool
	}{
		{name: "implicit equality exponent", filter: map[string]any{"scientific": json.Number("1e3")}, want: true},
		{name: "eq negative zero", filter: map[string]any{"negativeZero": map[string]any{"$eq": json.Number("-0")}}, want: true},
		{name: "eq rounded unsafe integer", filter: map[string]any{"rounded": map[string]any{"$eq": json.Number("9007199254740993")}}, want: true},
		{name: "numeric filter retains native text compatibility", filter: map[string]any{"text": json.Number("1e3")}, want: true},
		{name: "in scalar", filter: map[string]any{"scientific": map[string]any{"$in": []any{json.Number("999"), json.Number("1e3")}}}, want: true},
		{name: "in metadata array", filter: map[string]any{"array": map[string]any{"$in": []any{json.Number("1e3")}}}, want: true},
		{name: "nin canonical match", filter: map[string]any{"scientific": map[string]any{"$nin": []any{json.Number("1e3")}}}, want: false},
		{name: "nin rounded unsafe integer", filter: map[string]any{"rounded": map[string]any{"$nin": []any{json.Number("9007199254740993")}}}, want: false},
		{name: "nin no match", filter: map[string]any{"scientific": map[string]any{"$nin": []any{json.Number("999")}}}, want: true},
	}
	for _, test := range filters {
		t.Run(test.name, func(t *testing.T) {
			got, err := matches(metadata, test.filter)
			if err != nil {
				t.Fatalf("matches() error = %v", err)
			}
			if got != test.want {
				t.Fatalf("matches() = %t, want %t", got, test.want)
			}
		})
	}

	invalid := []map[string]any{
		{"n": json.Number("1e309")},
		{"n": map[string]any{"$eq": json.Number("NaN")}},
		{"n": map[string]any{"$in": []any{json.Number("1"), json.Number("1e309")}}},
		{"n": map[string]any{"$nin": []any{json.Number("-1e309")}}},
	}
	for _, filter := range invalid {
		if err := validateQueryFilter(filter); !errors.Is(err, ErrInvalid) {
			t.Errorf("non-finite filter %#v error = %v, want ErrInvalid", filter, err)
		}
	}
}

func TestPGVectorNumericEqualityArgumentsUseJavaScriptCanonicalText(t *testing.T) {
	tests := []struct {
		name   string
		filter map[string]any
		want   []any
	}{
		{name: "equality", filter: map[string]any{"n": map[string]any{"$eq": json.Number("1e3")}}, want: []any{"n", "1000"}},
		{name: "in", filter: map[string]any{"n": map[string]any{"$in": []any{json.Number("1e3"), json.Number("-0"), json.Number("9007199254740993")}}}, want: []any{"n", "1000", "0", "9007199254740992"}},
		{name: "nin", filter: map[string]any{"n": map[string]any{"$nin": []any{json.Number("1e20"), json.Number("1e21")}}}, want: []any{"n", "100000000000000000000", "1e+21"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateQueryFilter(test.filter); err != nil {
				t.Fatalf("validateQueryFilter() error = %v", err)
			}
			args := []any{}
			if _, err := pgVectorFilterSQL(test.filter, &args); err != nil {
				t.Fatalf("pgVectorFilterSQL() error = %v", err)
			}
			if !reflect.DeepEqual(args, test.want) {
				t.Fatalf("arguments = %#v, want %#v", args, test.want)
			}
		})
	}
}

func TestQuerySupportsMoreThanOneThousandExactCandidatesIntegration(t *testing.T) {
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

	service := New(db)
	bucket := "vector-limit-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), bucket); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), "delete from storage.vectors where bucket_name=$1", bucket); err != nil {
				return err
			}
			if _, err := tx.Exec(context.Background(), "delete from storage.vector_indexes where bucket_id=$1", bucket); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), "delete from storage.buckets_vectors where id=$1", bucket)
			return err
		})
	}()
	if err := service.CreateIndex(t.Context(), Index{Bucket: bucket, Name: "index", DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}); err != nil {
		t.Fatal(err)
	}
	if err := service.Put(t.Context(), bucket, "index", []Item{
		{Key: "closest", Data: []float64{1, 0}, Metadata: map[string]any{"kind": "test"}},
		{Key: "farther", Data: []float64{0, 1}, Metadata: map[string]any{"kind": "test"}},
	}); err != nil {
		t.Fatal(err)
	}
	dataOnly, err := service.Get(t.Context(), bucket, "index", []string{"closest"}, true, false)
	if err != nil || len(dataOnly) != 1 || len(dataOnly[0].Data) != 2 || dataOnly[0].Metadata != nil {
		t.Fatalf("JSONB data-only Get() = %+v, %v", dataOnly, err)
	}
	metadataOnly, err := service.Get(t.Context(), bucket, "index", []string{"closest"}, false, true)
	if err != nil || len(metadataOnly) != 1 || metadataOnly[0].Data != nil || metadataOnly[0].Metadata["kind"] != "test" {
		t.Fatalf("JSONB metadata-only Get() = %+v, %v", metadataOnly, err)
	}
	page, next, err := service.List(t.Context(), bucket, "index", "", 1, 0, 0, false, false)
	if err != nil || len(page) != 1 || page[0].Key != "closest" || next != "closest" {
		t.Fatalf("first List() page = %+v, %q, %v", page, next, err)
	}
	page, next, err = service.List(t.Context(), bucket, "index", next, 1, 0, 0, false, false)
	if err != nil || len(page) != 1 || page[0].Key != "farther" || next != "" {
		t.Fatalf("second List() page = %+v, %q, %v", page, next, err)
	}
	segmented := map[string]bool{}
	for segmentIndex := 0; segmentIndex < 2; segmentIndex++ {
		segmentPage, segmentNext, err := service.List(t.Context(), bucket, "index", "", 10, 2, segmentIndex, false, false)
		if err != nil || segmentNext != "" {
			t.Fatalf("segmented List(%d) = %+v, %q, %v", segmentIndex, segmentPage, segmentNext, err)
		}
		for _, item := range segmentPage {
			if segmented[item.Key] {
				t.Fatalf("vector %q appeared in multiple segments", item.Key)
			}
			segmented[item.Key] = true
		}
	}
	if len(segmented) != 2 || !segmented["closest"] || !segmented["farther"] {
		t.Fatalf("segmented List() keys = %v", segmented)
	}
	result, metric, err := service.Query(t.Context(), bucket, "index", []float64{1, 0}, map[string]any{"kind": "test"}, 1, true, true)
	if err != nil || metric != "cosine" || len(result) != 1 || result[0].Key != "closest" || result[0].Distance == nil || *result[0].Distance != 0 {
		t.Fatalf("bounded exact Query() = %+v, %q, %v", result, metric, err)
	}
	for _, topK := range []int{-1, maxQueryTopK + 1} {
		if _, _, err := service.Query(t.Context(), bucket, "index", []float64{1, 0}, nil, topK, false, false); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Query(topK=%d) error = %v", topK, err)
		}
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `update storage.vectors set data='[0,1]'::jsonb where bucket_name=$1 and index_name='index'`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
			insert into storage.vectors(bucket_name,index_name,key,data,metadata)
			select $1,'index',lpad(value::text,8,'0'),'[0,1]'::jsonb,'{}'::jsonb
			from generate_series(1,1001) value
			union all select $1,'index','zzzz-closest','[1,0]'::jsonb,'{}'::jsonb`, bucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}

	result, _, err = service.Query(t.Context(), bucket, "index", []float64{1, 0}, nil, 1, false, true)
	if err != nil || len(result) != 1 || result[0].Key != "zzzz-closest" || result[0].Distance == nil || *result[0].Distance != 0 {
		t.Fatalf("Query() above 1000 candidates = %+v, %v", result, err)
	}

	// The row-count limit is gone, but the payload fence remains explicit and
	// testable. Direct SQL deliberately bypasses normal metadata validation so
	// one fixture can exercise the query-level protection without thousands of
	// API writes. PostgreSQL returns only stats for this oversized candidate.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "delete from storage.vectors where bucket_name=$1 and index_name='index'", bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
			insert into storage.vectors(bucket_name,index_name,key,data,metadata)
			values($1,'index','oversized','[1,0]'::jsonb,jsonb_build_object('payload',repeat('x',$2)))`, bucket, maxExactQueryPayloadBytes+1)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	_, _, err = service.Query(t.Context(), bucket, "index", []float64{1, 0}, nil, 1, false, false)
	if !errors.Is(err, ErrQueryRequiresANN) {
		t.Fatalf("oversized exact Query() error = %v, want ErrQueryRequiresANN", err)
	}
}

func TestVectorQuotaAndConcurrentCreationIntegration(t *testing.T) {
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

	// Existing vector data in a shared development database must not make this
	// test order-dependent. The fixture quota starts just above the live count.
	var baseline int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select count(*) from storage.buckets_vectors").Scan(&baseline)
	}); err != nil {
		t.Fatal(err)
	}
	prefix := "vector-quota-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), "delete from storage.vectors where bucket_name like $1", prefix+"%"); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), "delete from storage.vector_indexes where bucket_id like $1", prefix+"%"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), "delete from storage.buckets_vectors where id like $1", prefix+"%")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx := context.Background()
		_ = db.Super(cleanupCtx, func(tx pgx.Tx) error {
			if _, err := tx.Exec(cleanupCtx, "delete from storage.vectors where bucket_name like $1", prefix+"%"); err != nil {
				return err
			}
			if _, err := tx.Exec(cleanupCtx, "delete from storage.vector_indexes where bucket_id like $1", prefix+"%"); err != nil {
				return err
			}
			_, err := tx.Exec(cleanupCtx, "delete from storage.buckets_vectors where id like $1", prefix+"%")
			return err
		})
	}()

	service := New(db, baseline+2, 2)
	if err := service.CreateIndex(t.Context(), Index{Bucket: prefix + "missing", Name: "index", DataType: "float32", Dimension: 2, DistanceMetric: "cosine"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("CreateIndex() for missing bucket error = %v, want not found", err)
	}
	for _, name := range []string{prefix + "sequential-a", prefix + "sequential-b"} {
		if err := service.CreateBucket(t.Context(), name); err != nil {
			t.Fatalf("CreateBucket(%q): %v", name, err)
		}
	}
	if err := service.CreateBucket(t.Context(), prefix+"sequential-a"); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate bucket error = %v, want conflict", err)
	}
	err = service.CreateBucket(t.Context(), prefix+"over-limit")
	if !errors.Is(err, ErrQuotaExceeded) || !errors.Is(err, ErrMaxBucketsExceeded) {
		t.Fatalf("bucket quota error = %v", err)
	}
	var quota *QuotaError
	if !errors.As(err, &quota) || quota.Limit != baseline+2 || quota.Resource != "buckets" {
		t.Fatalf("bucket quota details = %#v", quota)
	}

	// Free the sequential fixture, then race more creators than the two available
	// slots. The global advisory lock makes the resulting count deterministic.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "delete from storage.buckets_vectors where id like $1", prefix+"sequential-%")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	concurrentBuckets := New(db, baseline+2, 2)
	results := make(chan error, 12)
	var group sync.WaitGroup
	for i := 0; i < cap(results); i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			results <- concurrentBuckets.CreateBucket(t.Context(), fmt.Sprintf("%sconcurrent-%02d", prefix, i))
		}(i)
	}
	group.Wait()
	close(results)
	successes := 0
	for err := range results {
		if err == nil {
			successes++
			continue
		}
		if !errors.Is(err, ErrMaxBucketsExceeded) {
			t.Fatalf("concurrent bucket creation error = %v", err)
		}
	}
	if successes != 2 {
		t.Fatalf("concurrent bucket successes = %d, want 2", successes)
	}
	var createdBuckets int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select count(*) from storage.buckets_vectors where id like $1", prefix+"concurrent-%").Scan(&createdBuckets)
	}); err != nil || createdBuckets != 2 {
		t.Fatalf("concurrent bucket count = %d, %v; want 2", createdBuckets, err)
	}
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "delete from storage.buckets_vectors where id like $1", prefix+"concurrent-%")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	indexBucket := prefix + "indexes"
	if err := concurrentBuckets.CreateBucket(t.Context(), indexBucket); err != nil {
		t.Fatal(err)
	}
	newIndex := func(name string) error {
		return concurrentBuckets.CreateIndex(t.Context(), Index{Bucket: indexBucket, Name: name, DataType: "float32", Dimension: 2, DistanceMetric: "cosine"})
	}
	indexResults := make(chan error, 12)
	for i := 0; i < cap(indexResults); i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			indexResults <- newIndex(fmt.Sprintf("index-%02d", i))
		}(i)
	}
	group.Wait()
	close(indexResults)
	successes = 0
	for err := range indexResults {
		if err == nil {
			successes++
			continue
		}
		if !errors.Is(err, ErrMaxIndexesExceeded) {
			t.Fatalf("concurrent index creation error = %v", err)
		}
	}
	if successes != 2 {
		t.Fatalf("concurrent index successes = %d, want 2", successes)
	}
	var createdIndexes int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), "select count(*) from storage.vector_indexes where bucket_id=$1", indexBucket).Scan(&createdIndexes)
	}); err != nil || createdIndexes != 2 {
		t.Fatalf("concurrent index count = %d, %v; want 2", createdIndexes, err)
	}
	indexes, _, err := concurrentBuckets.ListIndexes(t.Context(), indexBucket, "", "", 10)
	if err != nil || len(indexes) != 2 {
		t.Fatalf("ListIndexes() after concurrent create = %+v, %v", indexes, err)
	}
	if err := newIndex(indexes[0].Name); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate index at quota error = %v, want conflict", err)
	}
	if err := concurrentBuckets.DeleteBucket(t.Context(), indexBucket); !errors.Is(err, ErrBucketNotEmpty) {
		t.Fatalf("DeleteBucket() with indexes error = %v, want bucket not empty", err)
	}
	err = newIndex("over-limit")
	if !errors.Is(err, ErrQuotaExceeded) || !errors.Is(err, ErrMaxIndexesExceeded) {
		t.Fatalf("index quota error = %v", err)
	}
	quota = nil
	if !errors.As(err, &quota) || quota.Limit != 2 || quota.Resource != "indexes" {
		t.Fatalf("index quota details = %#v", quota)
	}
}

func metadataWithSize(t *testing.T, key string, target int) map[string]any {
	t.Helper()
	empty := map[string]any{key: ""}
	encoded, err := jsonBytes(empty)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > target {
		t.Fatalf("target %d is too small for metadata key %q", target, key)
	}
	result := map[string]any{key: strings.Repeat("x", target-len(encoded))}
	encoded, err = jsonBytes(result)
	if err != nil || len(encoded) != target {
		t.Fatalf("metadata encoded length = %d, %v; want %d", len(encoded), err, target)
	}
	return result
}
