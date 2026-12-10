// Package vector implements the capability-gated Storage Vector HTTP model.
package vector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

var (
	ErrNotFound = errors.New("vector resource not found")
	ErrInvalid  = errors.New("invalid vector request")
	// ErrConflict identifies attempts to create an already existing vector
	// resource.  Callers should use errors.Is rather than comparing the text:
	// the concrete error includes the native-compatible resource and name.
	ErrConflict = errors.New("vector resource already exists")
	// ErrQuotaExceeded is the common parent for the two native vector quota
	// errors below.  The concrete QuotaError exposes both the resource and its
	// configured limit through errors.As.
	ErrQuotaExceeded         = errors.New("vector resource quota exceeded")
	ErrMaxBucketsExceeded    = errors.New("vector bucket quota exceeded")
	ErrMaxIndexesExceeded    = errors.New("vector index quota exceeded")
	ErrBucketNotEmpty        = errors.New("vector bucket is not empty")
	ErrQueryRequiresANN      = errors.New("exact vector query exceeds the safe scan limit; configure an ANN vector backend")
	ErrBackendUnavailable    = errors.New("vector backend is unavailable")
	ErrAccessDenied          = errors.New("access denied to vector backend")
	ErrProviderFailure       = errors.New("vector provider request failed")
	errPGVectorDeletePending = errors.New("pgvector index deletion is pending")
)

const (
	// The public S3 Vectors contract accepts up to 4096 dimensions. pgvector's
	// halfvec type is currently limited to 4000; that provider reports the
	// narrower capability at index creation time rather than silently storing a
	// different representation.
	maxVectorDimensions        = 4_096
	maxPGVectorDimensions      = 4_000
	maxPutVectors              = 500
	maxQueryTopK               = 100
	maxSegmentCount            = 16
	maxMetadataKeys            = 50
	maxTotalMetadataBytes      = 40 * 1_024
	maxFilterableMetadataBytes = 2 * 1_024

	// JSONB vectors do not have an ANN index. Exact search is bounded by the
	// encoded candidate payload, rather than by row count: small vectors in an
	// index with more than 1,000 rows remain queryable, while an oversized scan
	// is rejected before PostgreSQL transfers candidates to the Go process.
	maxExactQueryPayloadBytes = 32 * 1_024 * 1_024
	maxResourceListResults    = 500

	defaultMaxBuckets = 10
	defaultMaxIndexes = 20
)

type Backend string

const (
	BackendPGVector Backend = "pgvector"
	BackendJSONB    Backend = "jsonb"
	BackendS3       Backend = "s3"
)

const (
	vectorResourceKind = "vector"
	vectorLease        = 5 * time.Minute
)

var indexNamePattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9.-]{1,43})?[a-z0-9]$`)

// ConflictError is returned when creating a vector bucket or index that
// already exists.  Its message follows the native Storage API contract.
type ConflictError struct {
	Resource string
	Name     string
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf(`%s %q already exists`, e.Resource, e.Name)
}

func (e *ConflictError) Is(target error) bool { return target == ErrConflict }

// NotFoundError retains the native resource name in the public Vector error
// message while remaining compatible with errors.Is(err, ErrNotFound).
type NotFoundError struct{ Name string }

func (e *NotFoundError) Error() string { return fmt.Sprintf(`resource %q not found`, e.Name) }

func (e *NotFoundError) Is(target error) bool { return target == ErrNotFound }

type BucketNotEmptyError struct{ Name string }

func (e *BucketNotEmptyError) Error() string {
	return fmt.Sprintf(`Vector Bucket %q not empty`, e.Name)
}

func (e *BucketNotEmptyError) Is(target error) bool { return target == ErrBucketNotEmpty }

// QuotaError is returned when a successful creation would exceed a configured
// vector resource limit. Resource is "buckets" or "indexes".
type QuotaError struct {
	Resource string
	Limit    int
}

func (e *QuotaError) Error() string {
	return fmt.Sprintf("Maximum number of %s exceeded. Max allowed is %d. Contact support to increase your limit.", e.Resource, e.Limit)
}

func (e *QuotaError) Is(target error) bool {
	return target == ErrQuotaExceeded ||
		(target == ErrMaxBucketsExceeded && e.Resource == "buckets") ||
		(target == ErrMaxIndexesExceeded && e.Resource == "indexes")
}

type Service struct {
	db             *database.Pool
	vectorDB       *database.Pool
	metadataTx     func(context.Context, func(pgx.Tx) error) error
	vectorTx       func(context.Context, func(pgx.Tx) error) error
	maxBuckets     int
	maxIndexes     int
	backend        Backend
	tenantID       string
	autoMigrate    bool
	s3Store        S3Store
	s3Buckets      []string
	s3InitErr      error
	coordinationDB *database.Pool
	multiTenant    bool
	// pgVectorDeleteCheckpoint is a test-only crash injection seam. Production
	// constructors leave it nil; durable deletion correctness never depends on
	// an in-process callback.
	pgVectorDeleteCheckpoint func(string) error
}

type Options struct {
	Backend          Backend
	TenantID         string
	MaxBuckets       int
	MaxIndexes       int
	StoreMigrations  bool
	LimitsConfigured bool
	S3Buckets        []string
	S3Region         string
	S3Endpoint       string
	AWSAccessKeyID   string
	AWSSecretKey     string
	AWSSessionToken  string
	CoordinationDB   *database.Pool
	// VectorDB stores physical pgvector tables. Logical bucket/index metadata
	// always remains in db. Multitenant callers leave this nil to use the tenant
	// database for both roles.
	VectorDB    *database.Pool
	MultiTenant bool
	// S3Store is primarily an injection seam for deterministic contract tests.
	// Runtime callers normally leave it nil and use the official AWS SDK client.
	S3Store S3Store
}

// New creates a vector service. Limits optionally overrides the native
// single-tenant defaults: 10 vector buckets and 20 indexes per bucket. A
// omitted values retain the defaults. Explicit zero is meaningful for a
// multitenant feature record and denies creation, matching native Storage.
func New(db *database.Pool, limits ...int) *Service {
	maxBuckets, maxIndexes := defaultMaxBuckets, defaultMaxIndexes
	if len(limits) > 0 && limits[0] >= 0 {
		maxBuckets = limits[0]
	}
	if len(limits) > 1 && limits[1] >= 0 {
		maxIndexes = limits[1]
	}
	return &Service{db: db, vectorDB: db, maxBuckets: maxBuckets, maxIndexes: maxIndexes, backend: BackendJSONB, tenantID: "default"}
}

// NewWithOptions is the runtime constructor. The JSONB implementation is kept
// as an explicit compatibility fallback; production callers select a backend
// through VECTOR_BUCKET_PROVIDER.
func NewWithOptions(db *database.Pool, options Options) *Service {
	backend := options.Backend
	if backend == "" {
		backend = BackendPGVector
	}
	maxBuckets, maxIndexes := defaultMaxBuckets, defaultMaxIndexes
	if options.LimitsConfigured {
		if options.MaxBuckets >= 0 {
			maxBuckets = options.MaxBuckets
		}
		if options.MaxIndexes >= 0 {
			maxIndexes = options.MaxIndexes
		}
	}
	tenantID := strings.TrimSpace(options.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}
	vectorDB := options.VectorDB
	if vectorDB == nil {
		vectorDB = db
	}
	service := &Service{
		db:             db,
		vectorDB:       vectorDB,
		maxBuckets:     maxBuckets,
		maxIndexes:     maxIndexes,
		backend:        backend,
		tenantID:       tenantID,
		autoMigrate:    options.StoreMigrations,
		s3Store:        options.S3Store,
		s3Buckets:      append([]string(nil), options.S3Buckets...),
		coordinationDB: options.CoordinationDB,
		multiTenant:    options.MultiTenant,
	}
	if db != nil {
		service.metadataTx = db.Super
	}
	if vectorDB != nil {
		service.vectorTx = vectorDB.Super
	}
	if service.coordinationDB == nil && !service.multiTenant {
		service.coordinationDB = db
	}
	if backend == BackendS3 && service.s3Store == nil {
		service.s3Store, service.s3InitErr = newAWSS3Store(context.Background(), AWSStoreConfig{
			Region:          options.S3Region,
			Endpoint:        options.S3Endpoint,
			AccessKeyID:     options.AWSAccessKeyID,
			SecretAccessKey: options.AWSSecretKey,
			SessionToken:    options.AWSSessionToken,
		})
	}
	return service
}

type Bucket struct {
	Name      string
	CreatedAt time.Time
}
type Index struct {
	Bucket         string
	Name           string
	DataType       string
	Dimension      int
	DistanceMetric string
	NonFilterable  []string
	CreatedAt      time.Time
}

func vectorMetadataConfiguration(nonFilterable []string) any {
	if len(nonFilterable) == 0 {
		return nil
	}
	return map[string]any{
		"nonFilterableMetadataKeys": append([]string(nil), nonFilterable...),
	}
}

type Item struct {
	Key      string         `json:"key"`
	Data     []float64      `json:"-"`
	Metadata map[string]any `json:"metadata,omitempty"`
	Distance *float64       `json:"distance,omitempty"`
}

type encodedItem struct {
	item     Item
	data     []byte
	metadata []byte
}

type pgVectorCreateRecoveryAttemptKey struct{}

func (s *Service) CreateBucket(ctx context.Context, name string) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if name == "" || len(name) > 63 {
		return ErrInvalid
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		// The quota is global. Keep the count and insertion in the same
		// transaction while holding one cross-process PostgreSQL advisory lock.
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-bucket-count',0))`); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, "select exists(select 1 from storage.buckets_vectors where id=$1)", name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return &ConflictError{Resource: "vector bucket", Name: name}
		}
		var count int
		if err := tx.QueryRow(ctx, "select count(*) from storage.buckets_vectors").Scan(&count); err != nil {
			return err
		}
		if count >= s.maxBuckets {
			return &QuotaError{Resource: "buckets", Limit: s.maxBuckets}
		}
		_, err := tx.Exec(ctx, "insert into storage.buckets_vectors(id) values ($1)", name)
		return normalize(err)
	})
}
func (s *Service) DeleteBucket(ctx context.Context, name string) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if s.backend == BackendPGVector {
		if err := s.reconcilePGVectorDeletions(ctx, name); err != nil {
			return err
		}
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1,0))", "go-storage:vector-index-count:"+name); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-bucket-count',0))`); err != nil {
			return err
		}
		var indexes int
		if err := tx.QueryRow(ctx, "select count(*) from storage.vector_indexes where bucket_id=$1", name).Scan(&indexes); err != nil {
			return err
		}
		if indexes > 0 {
			return &BucketNotEmptyError{Name: name}
		}
		if s.backend == BackendPGVector {
			if _, err := tx.Exec(ctx, `delete from public.shard s
				where s.kind=$1 and s.shard_key=$2
				  and not exists (select 1 from public.shard_slots sl where sl.shard_id=s.id and sl.resource_id is not null)
				  and not exists (select 1 from public.shard_reservation r where r.shard_id=s.id)`, vectorResourceKind, "pgvector__"+name); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, "delete from storage.buckets_vectors where id=$1", name)
		if err != nil {
			return err
		}
		// Native DELETE is idempotent: zero matching rows still returns 200.
		return nil
	})
}
func (s *Service) GetBucket(ctx context.Context, name string) (Bucket, error) {
	var result Bucket
	if err := s.backendError(); err != nil {
		return result, err
	}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, "select id,created_at from storage.buckets_vectors where id=$1", name).Scan(&result.Name, &result.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return &NotFoundError{Name: name}
		}
		return err
	})
	return result, err
}
func (s *Service) ListBuckets(ctx context.Context, prefix, token string, limit int) ([]Bucket, string, error) {
	if err := s.backendError(); err != nil {
		return nil, "", err
	}
	if limit == 0 {
		limit = maxResourceListResults
	}
	if limit < 0 || limit > maxResourceListResults {
		return nil, "", ErrInvalid
	}
	var output []Bucket
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select id,created_at from storage.buckets_vectors where id like $1 escape '\' and id > $2 order by id limit $3`, escapeLike(prefix)+"%", token, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var b Bucket
			if err := rows.Scan(&b.Name, &b.CreatedAt); err != nil {
				return err
			}
			output = append(output, b)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(output) > limit {
		next = output[limit-1].Name
		output = output[:limit]
	}
	return output, next, nil
}
func (s *Service) CreateIndex(ctx context.Context, index Index) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if err := s.validateIndex(index); err != nil {
		return ErrInvalid
	}
	if s.backend == BackendPGVector {
		if _, err := s.reconcilePGVectorDeletionIfPending(ctx, index.Bucket, index.Name); err != nil {
			return err
		}
	}
	if s.usesExternalPGVectorDatabase() {
		err := s.createExternalPGVectorIndex(ctx, index)
		if errors.Is(err, errPGVectorDeletePending) {
			return s.retryCreateIndexAfterDeletion(ctx, index)
		}
		return err
	}
	var createdAt time.Time
	var s3Placement s3Placement
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		if s.backend == BackendPGVector {
			if err := lockExternalPGVectorMetadataTx(ctx, tx, s.tenantID, index.Bucket, index.Name); err != nil {
				return err
			}
			if err := s.verifyPGVectorPhysicalDatabaseBindingTx(ctx, tx); err != nil {
				return err
			}
			var deletionPending bool
			if err := tx.QueryRow(ctx, `select exists(
  select 1 from storage.vector_index_deletions
  where tenant_id=$1 and bucket_id=$2 and index_name=$3
)`, s.tenantID, index.Bucket, index.Name).Scan(&deletionPending); err != nil {
				return err
			}
			if deletionPending {
				return errPGVectorDeletePending
			}
		} else {
			// Index limits are bucket scoped, so independent buckets retain
			// concurrency while all contenders for one bucket are serialized.
			if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1,0))", "go-storage:vector-index-count:"+index.Bucket); err != nil {
				return err
			}
		}
		var bucketExists bool
		if err := tx.QueryRow(ctx, "select exists(select 1 from storage.buckets_vectors where id=$1)", index.Bucket).Scan(&bucketExists); err != nil {
			return err
		}
		if !bucketExists {
			return &NotFoundError{Name: index.Bucket}
		}
		var exists bool
		if err := tx.QueryRow(ctx, "select exists(select 1 from storage.vector_indexes where bucket_id=$1 and name=$2)", index.Bucket, index.Name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return &ConflictError{Resource: "vector index", Name: index.Name}
		}
		var count int
		if err := tx.QueryRow(ctx, "select count(*) from storage.vector_indexes where bucket_id=$1", index.Bucket).Scan(&count); err != nil {
			return err
		}
		if count >= s.maxIndexes {
			return &QuotaError{Resource: "indexes", Limit: s.maxIndexes}
		}
		if err := tx.QueryRow(ctx, "insert into storage.vector_indexes(bucket_id,name,data_type,dimension,distance_metric,metadata_configuration) values($1,$2,$3,$4,$5,$6) returning created_at", index.Bucket, index.Name, index.DataType, index.Dimension, index.DistanceMetric, vectorMetadataConfiguration(index.NonFilterable)).Scan(&createdAt); err != nil {
			return normalize(err)
		}
		if s.backend == BackendPGVector && !s.usesExternalPGVectorDatabase() {
			return s.createPGVectorIndexTx(ctx, tx, index)
		}
		if s.backend == BackendS3 && s.multiTenant {
			physicalIndex := s.tenantID + "-" + index.Name
			var reserveErr error
			if s.coordinationDB == s.db {
				s3Placement, reserveErr = s.reserveS3PlacementTx(ctx, tx, index.Bucket, index.Name, physicalIndex)
			} else {
				s3Placement, reserveErr = s.reserveS3Placement(ctx, index.Bucket, index.Name)
			}
			return reserveErr
		}
		return nil
	})
	if err != nil {
		if s.backend == BackendPGVector && errors.Is(err, errPGVectorDeletePending) {
			return s.retryCreateIndexAfterDeletion(ctx, index)
		}
		if s.backend == BackendS3 && errors.Is(err, ErrConflict) {
			return s.recoverS3Index(ctx, index, err)
		}
		return err
	}
	if s.backend != BackendS3 {
		return nil
	}
	return s.createS3Index(ctx, index, createdAt, s3Placement)
}

func (s *Service) retryCreateIndexAfterDeletion(ctx context.Context, index Index) error {
	attempts, _ := ctx.Value(pgVectorCreateRecoveryAttemptKey{}).(int)
	if attempts >= 8 {
		return fmt.Errorf("%w: pgvector index deletion kept changing during create", ErrProviderFailure)
	}
	if _, err := s.reconcilePGVectorDeletion(ctx, index.Bucket, index.Name); err != nil {
		return err
	}
	retryCtx := context.WithValue(ctx, pgVectorCreateRecoveryAttemptKey{}, attempts+1)
	return s.CreateIndex(retryCtx, index)
}

func (s *Service) DeleteIndex(ctx context.Context, bucket, name string) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if s.backend == BackendS3 {
		return s.deleteS3Index(ctx, bucket, name)
	}
	if s.backend == BackendPGVector {
		return s.deletePGVectorIndex(ctx, bucket, name)
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtextextended($1,0))", "go-storage:vector-index-count:"+bucket); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, "select exists(select 1 from storage.vector_indexes where bucket_id=$1 and name=$2)", bucket, name).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return &NotFoundError{Name: name}
		}
		tag, err := tx.Exec(ctx, "delete from storage.vector_indexes where bucket_id=$1 and name=$2", bucket, name)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}
func (s *Service) GetIndex(ctx context.Context, bucket, name string) (Index, error) {
	var output Index
	if err := s.backendError(); err != nil {
		return output, err
	}
	if s.backend == BackendPGVector {
		if _, err := s.reconcilePGVectorDeletionIfPending(ctx, bucket, name); err != nil {
			return output, err
		}
	}
	output.Bucket = bucket
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, "select name,data_type,dimension,distance_metric,coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb),created_at from storage.vector_indexes where bucket_id=$1 and name=$2", bucket, name).Scan(&output.Name, &output.DataType, &output.Dimension, &output.DistanceMetric, &output.NonFilterable, &output.CreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return &NotFoundError{Name: name}
		}
		return err
	})
	return output, err
}
func (s *Service) ListIndexes(ctx context.Context, bucket, prefix, token string, limit int) ([]Index, string, error) {
	if err := s.backendError(); err != nil {
		return nil, "", err
	}
	if s.backend == BackendPGVector {
		if err := s.reconcilePGVectorDeletions(ctx, bucket); err != nil {
			return nil, "", err
		}
	}
	if limit == 0 {
		limit = maxResourceListResults
	}
	if limit < 0 || limit > maxResourceListResults {
		return nil, "", ErrInvalid
	}
	output := []Index{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select name,data_type,dimension,distance_metric,coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb),created_at from storage.vector_indexes where bucket_id=$1 and name like $2 escape '\' and name>$3 order by name limit $4`, bucket, escapeLike(prefix)+"%", token, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			item := Index{Bucket: bucket}
			if err := rows.Scan(&item.Name, &item.DataType, &item.Dimension, &item.DistanceMetric, &item.NonFilterable, &item.CreatedAt); err != nil {
				return err
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(output) > limit {
		next = output[limit-1].Name
		output = output[:limit]
	}
	return output, next, nil
}
func (s *Service) Put(ctx context.Context, bucket, name string, items []Item) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if len(items) == 0 || len(items) > maxPutVectors {
		return ErrInvalid
	}
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		if !validVectorKey(item.Key) {
			return ErrInvalid
		}
		if _, exists := seen[item.Key]; exists {
			return ErrInvalid
		}
		seen[item.Key] = struct{}{}
	}
	var index Index
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	var err error
	if s.backend == BackendPGVector {
		index, expectedPhysicalDatabase, err = s.pgVectorIndexAndPhysicalDatabaseBinding(ctx, bucket, name)
	} else {
		index, err = s.GetIndex(ctx, bucket, name)
	}
	if err != nil {
		return err
	}
	encoded := make([]encodedItem, 0, len(items))
	for _, item := range items {
		if err := validate(index, item); err != nil {
			return err
		}
		if err := validateMetadata(index, item.Metadata); err != nil {
			return err
		}
		data, err := jsonBytes(item.Data)
		if err != nil {
			return ErrInvalid
		}
		metadata := []byte("{}")
		if item.Metadata != nil {
			metadata, err = jsonBytes(item.Metadata)
			if err != nil {
				return ErrInvalid
			}
		}
		encoded = append(encoded, encodedItem{item: item, data: data, metadata: metadata})
	}
	if s.backend == BackendPGVector {
		return s.putPGVector(ctx, expectedPhysicalDatabase, index, encoded)
	}
	if s.backend == BackendS3 {
		placement, err := s.resolveS3Placement(ctx, bucket, name)
		if err != nil {
			return err
		}
		return s.s3Store.Put(ctx, placement.Bucket, placement.Index, items)
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		for _, input := range encoded {
			_, err := tx.Exec(ctx, "insert into storage.vectors(bucket_name,index_name,key,data,metadata,updated_at) values($1,$2,$3,$4,$5,now()) on conflict(bucket_name,index_name,key) do update set data=excluded.data,metadata=excluded.metadata,updated_at=now()", bucket, name, input.item.Key, input.data, input.metadata)
			if err != nil {
				return err
			}
		}
		return nil
	})
}
func (s *Service) List(ctx context.Context, bucket, name, token string, limit, segmentCount, segmentIndex int, includeData, includeMetadata bool) ([]Item, string, error) {
	if err := s.backendError(); err != nil {
		return nil, "", err
	}
	if limit == 0 {
		limit = 500
	}
	if limit < 0 || limit > 1000 {
		return nil, "", ErrInvalid
	}
	if segmentCount < 0 || segmentCount > maxSegmentCount || segmentIndex < 0 || segmentIndex >= max(1, segmentCount) {
		return nil, "", ErrInvalid
	}
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	if s.backend == BackendPGVector {
		if _, binding, err := s.pgVectorIndexAndPhysicalDatabaseBinding(ctx, bucket, name); err != nil {
			return nil, "", err
		} else {
			expectedPhysicalDatabase = binding
		}
	} else if _, err := s.GetIndex(ctx, bucket, name); err != nil {
		return nil, "", err
	}
	if s.backend == BackendS3 {
		placement, err := s.resolveS3Placement(ctx, bucket, name)
		if err != nil {
			return nil, "", err
		}
		return s.s3Store.List(ctx, placement.Bucket, placement.Index, token, limit, segmentCount, segmentIndex, includeData, includeMetadata)
	}
	var items []Item
	var err error
	if s.backend == BackendPGVector {
		items, err = s.readPGVectorList(ctx, expectedPhysicalDatabase, bucket, name, token, limit, segmentCount, segmentIndex, includeData, includeMetadata)
	} else {
		items, err = s.readList(ctx, bucket, name, token, limit, segmentCount, segmentIndex, includeData, includeMetadata)
	}
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(items) > limit {
		next = items[limit-1].Key
		items = items[:limit]
	}
	for i := range items {
		if !includeData {
			items[i].Data = nil
		}
		if !includeMetadata {
			items[i].Metadata = nil
		}
	}
	return items, next, nil
}
func (s *Service) Get(ctx context.Context, bucket, name string, keys []string, includeData, includeMetadata bool) ([]Item, error) {
	if err := s.backendError(); err != nil {
		return nil, err
	}
	if !validKeys(keys, 100) {
		return nil, ErrInvalid
	}
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	if s.backend == BackendPGVector {
		if _, binding, err := s.pgVectorIndexAndPhysicalDatabaseBinding(ctx, bucket, name); err != nil {
			return nil, err
		} else {
			expectedPhysicalDatabase = binding
		}
	} else if _, err := s.GetIndex(ctx, bucket, name); err != nil {
		return nil, err
	}
	if s.backend == BackendS3 {
		placement, err := s.resolveS3Placement(ctx, bucket, name)
		if err != nil {
			return nil, err
		}
		return s.s3Store.Get(ctx, placement.Bucket, placement.Index, keys, includeData, includeMetadata)
	}
	var items []Item
	var err error
	if s.backend == BackendPGVector {
		items, err = s.readPGVectorKeys(ctx, expectedPhysicalDatabase, bucket, name, keys, includeData, includeMetadata)
	} else {
		items, err = s.read(ctx, bucket, name, "key = any($3)", includeData, includeMetadata, []any{bucket, name, keys})
	}
	if err != nil {
		return nil, err
	}
	for i := range items {
		if !includeData {
			items[i].Data = nil
		}
		if !includeMetadata {
			items[i].Metadata = nil
		}
	}
	return items, nil
}
func (s *Service) Delete(ctx context.Context, bucket, name string, keys []string) error {
	if err := s.backendError(); err != nil {
		return err
	}
	if !validKeys(keys, 500) {
		return ErrInvalid
	}
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	if s.backend == BackendPGVector {
		if _, binding, err := s.pgVectorIndexAndPhysicalDatabaseBinding(ctx, bucket, name); err != nil {
			return err
		} else {
			expectedPhysicalDatabase = binding
		}
	} else if s.backend == BackendS3 {
		if _, err := s.GetIndex(ctx, bucket, name); err != nil {
			return err
		}
	}
	if s.backend == BackendS3 {
		placement, err := s.resolveS3Placement(ctx, bucket, name)
		if err != nil {
			return err
		}
		return s.s3Store.Delete(ctx, placement.Bucket, placement.Index, keys)
	}
	if s.backend == BackendPGVector {
		return s.deletePGVectorItems(ctx, expectedPhysicalDatabase, bucket, name, keys)
	}
	return s.db.Super(ctx, func(tx pgx.Tx) error {
		query := "delete from storage.vectors where bucket_name=$1 and index_name=$2 and key=any($3)"
		args := []any{bucket, name, keys}
		_, err := tx.Exec(ctx, query, args...)
		return err
	})
}
func (s *Service) Query(ctx context.Context, bucket, name string, query []float64, filter map[string]any, topK int, includeMetadata, includeDistance bool) ([]Item, string, error) {
	if err := s.backendError(); err != nil {
		return nil, "", err
	}
	var index Index
	var expectedPhysicalDatabase pgVectorPhysicalDatabaseReference
	var err error
	if s.backend == BackendPGVector {
		index, expectedPhysicalDatabase, err = s.pgVectorIndexAndPhysicalDatabaseBinding(ctx, bucket, name)
	} else {
		index, err = s.GetIndex(ctx, bucket, name)
	}
	if err != nil {
		return nil, "", err
	}
	if err := validate(index, Item{Key: "query", Data: query}); err != nil {
		return nil, "", err
	}
	if topK == 0 {
		topK = 10
	}
	if topK < 1 || topK > maxQueryTopK {
		return nil, "", ErrInvalid
	}
	if filterUsesNonFilterableKey(filter, index.NonFilterable) {
		return nil, "", ErrInvalid
	}
	if err := validateQueryFilter(filter); err != nil {
		return nil, "", err
	}
	if s.backend == BackendPGVector {
		items, err := s.queryPGVector(ctx, expectedPhysicalDatabase, index, query, filter, topK, includeMetadata, includeDistance)
		return items, index.DistanceMetric, err
	}
	if s.backend == BackendS3 {
		placement, err := s.resolveS3Placement(ctx, bucket, name)
		if err != nil {
			return nil, "", err
		}
		return s.s3Store.Query(ctx, placement.Bucket, placement.Index, query, filter, topK, includeMetadata, includeDistance)
	}
	items, rowCount, payloadBytes, err := s.readQueryCandidates(ctx, bucket, name)
	if err != nil {
		return nil, "", err
	}
	if payloadBytes > maxExactQueryPayloadBytes {
		return nil, "", fmt.Errorf("%w (%d vectors require %d bytes; maximum %d bytes per query)", ErrQueryRequiresANN, rowCount, payloadBytes, maxExactQueryPayloadBytes)
	}
	result := items[:0]
	for _, item := range items {
		if err := validate(index, item); err != nil {
			return nil, "", fmt.Errorf("stored vector %q is invalid: %w", item.Key, err)
		}
		matched, err := matches(item.Metadata, filter)
		if err != nil {
			return nil, "", err
		}
		if !matched {
			continue
		}
		d := distance(index.DistanceMetric, query, item.Data)
		item.Distance = &d
		result = append(result, item)
	}
	items = result
	sort.Slice(items, func(i, j int) bool {
		a, b := *items[i].Distance, *items[j].Distance
		if a == b {
			return items[i].Key < items[j].Key
		}
		return a < b
	})
	if len(items) > topK {
		items = items[:topK]
	}
	for i := range items {
		if !includeMetadata {
			items[i].Metadata = nil
		}
		if !includeDistance {
			items[i].Distance = nil
		}
	}
	return items, index.DistanceMetric, nil
}

// readList applies both segmentation and pagination in PostgreSQL, matching
// the native pgvector adapter and keeping list memory proportional to the
// requested page rather than to the complete index.
func (s *Service) readList(ctx context.Context, bucket, name, token string, limit, segmentCount, segmentIndex int, includeData, includeMetadata bool) ([]Item, error) {
	output := []Item{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		query := "select " + vectorItemProjection("data", includeData, includeMetadata) + ` from storage.vectors
			where bucket_name=$1 and index_name=$2 and key>$3`
		args := []any{bucket, name, token}
		if segmentCount > 0 {
			query += ` and mod(abs(hashtext(key)::bigint),$4::bigint)=$5::bigint order by key limit $6`
			args = append(args, segmentCount, segmentIndex, limit+1)
		} else {
			query += ` order by key limit $4`
			args = append(args, limit+1)
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item Item
			var data, metadata []byte
			targets := []any{&item.Key}
			if includeData {
				targets = append(targets, &data)
			}
			if includeMetadata {
				targets = append(targets, &metadata)
			}
			if err := rows.Scan(targets...); err != nil {
				return err
			}
			if includeData {
				if err := json.Unmarshal(data, &item.Data); err != nil {
					return err
				}
			}
			if includeMetadata {
				if err := json.Unmarshal(metadata, &item.Metadata); err != nil {
					return err
				}
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	return output, err
}

// readQueryCandidates returns either the complete, payload-bounded exact-search
// input or only its statistics when the bound is exceeded. The SQL statement
// never transfers an oversized candidate set to the Go process. There is no
// row-count truncation: indexes above 1,000 rows remain exact while their
// encoded candidates fit maxExactQueryPayloadBytes.
func (s *Service) readQueryCandidates(ctx context.Context, bucket, name string) ([]Item, int, int64, error) {
	output := []Item{}
	var rowCount int
	var payloadBytes int64
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			with candidates as materialized (
				select key,data,metadata
				from storage.vectors
				where bucket_name=$1 and index_name=$2
			), stats as (
				select count(*)::integer as row_count,
				       coalesce(sum(octet_length(key)+octet_length(data::text)+octet_length(metadata::text)),0)::bigint as payload_bytes
				from candidates
			)
			select candidate.key,candidate.data,candidate.metadata,stats.row_count,stats.payload_bytes
			from stats
			left join lateral (
				select key,data,metadata from candidates
				where stats.payload_bytes <= $3
				order by key
			) candidate on true`, bucket, name, maxExactQueryPayloadBytes)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var key *string
			var data, metadata []byte
			if err := rows.Scan(&key, &data, &metadata, &rowCount, &payloadBytes); err != nil {
				return err
			}
			if key == nil {
				continue
			}
			var item Item
			item.Key = *key
			if err := json.Unmarshal(data, &item.Data); err != nil {
				return err
			}
			if err := json.Unmarshal(metadata, &item.Metadata); err != nil {
				return err
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	return output, rowCount, payloadBytes, err
}
func (s *Service) read(ctx context.Context, bucket, name, condition string, includeData, includeMetadata bool, args []any) ([]Item, error) {
	output := []Item{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		query := "select " + vectorItemProjection("data", includeData, includeMetadata) + " from storage.vectors where bucket_name=$1 and index_name=$2 and " + condition + " order by key"
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var item Item
			var data, metadata []byte
			targets := []any{&item.Key}
			if includeData {
				targets = append(targets, &data)
			}
			if includeMetadata {
				targets = append(targets, &metadata)
			}
			if err := rows.Scan(targets...); err != nil {
				return err
			}
			if includeData {
				if err := json.Unmarshal(data, &item.Data); err != nil {
					return err
				}
			}
			if includeMetadata {
				if err := json.Unmarshal(metadata, &item.Metadata); err != nil {
					return err
				}
			}
			output = append(output, item)
		}
		return rows.Err()
	})
	return output, err
}

// vectorItemProjection mirrors the native pgvector adapter: List/Get only ask
// PostgreSQL for the optional payloads the caller requested. dataExpression is
// always an internal column expression, never request input.
func vectorItemProjection(dataExpression string, includeData, includeMetadata bool) string {
	columns := []string{"key"}
	if includeData {
		columns = append(columns, dataExpression)
	}
	if includeMetadata {
		columns = append(columns, "metadata")
	}
	return strings.Join(columns, ",")
}
func validate(index Index, item Item) error {
	if index.Dimension < 1 || index.Dimension > maxVectorDimensions || !validVectorKey(item.Key) || len(item.Data) != index.Dimension {
		return ErrInvalid
	}
	for _, value := range item.Data {
		if math.IsNaN(value) || math.IsInf(value, 0) || value > math.MaxFloat32 || value < -math.MaxFloat32 {
			return ErrInvalid
		}
	}
	if index.DistanceMetric == "cosine" {
		var sum float64
		for _, v := range item.Data {
			sum += v * v
		}
		if sum == 0 {
			return ErrInvalid
		}
	}
	return nil
}

func validateMetadata(index Index, metadata map[string]any) error {
	if metadata == nil {
		return nil
	}
	if len(metadata) > maxMetadataKeys {
		return ErrInvalid
	}
	total, err := jsonBytes(metadata)
	if err != nil || len(total) > maxTotalMetadataBytes {
		return ErrInvalid
	}
	filterable := make(map[string]any, len(metadata))
	for key, value := range metadata {
		if !validMetadataValue(value) {
			return ErrInvalid
		}
		if !contains(index.NonFilterable, key) {
			filterable[key] = value
		}
	}
	encodedFilterable, err := jsonBytes(filterable)
	if err != nil || len(encodedFilterable) > maxFilterableMetadataBytes {
		return ErrInvalid
	}
	return nil
}

func jsonBytes(value any) ([]byte, error) {
	var output bytes.Buffer
	encoder := json.NewEncoder(&output)
	// JavaScript JSON.stringify, used by native Storage for these limits, does
	// not HTML-escape '<', '>' or '&'. Match its UTF-8 byte accounting.
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(output.Bytes(), []byte{'\n'}), nil
}

func validKeys(keys []string, maximum int) bool {
	if len(keys) == 0 || len(keys) > maximum {
		return false
	}
	for _, key := range keys {
		if !validVectorKey(key) {
			return false
		}
	}
	return true
}

func validVectorKey(key string) bool {
	return key != "" && len(key) <= 1_024
}

func validMetadataValue(value any) bool {
	if validMetadataPrimitive(value) {
		return true
	}
	if value == nil {
		return false
	}
	typed := reflect.ValueOf(value)
	if typed.Kind() != reflect.Slice && typed.Kind() != reflect.Array {
		return false
	}
	for i := 0; i < typed.Len(); i++ {
		if !validMetadataPrimitive(typed.Index(i).Interface()) {
			return false
		}
	}
	return true
}

func validMetadataPrimitive(value any) bool {
	switch typed := value.(type) {
	case string, bool:
		return true
	case float64:
		return !math.IsNaN(typed) && !math.IsInf(typed, 0)
	case float32:
		return !math.IsNaN(float64(typed)) && !math.IsInf(float64(typed), 0)
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	case json.Number:
		parsed, err := typed.Float64()
		return err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0)
	default:
		return false
	}
}
func normalize(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if strings.Contains(err.Error(), "duplicate key") {
		return ErrInvalid
	}
	return err
}
func contains(items []string, value string) bool {
	for _, item := range items {
		if item == value {
			return true
		}
	}
	return false
}

func escapeLike(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, `%`, `\%`)
	return strings.ReplaceAll(value, `_`, `\_`)
}

func filterUsesNonFilterableKey(filter any, nonFilterable []string) bool {
	record, ok := filter.(map[string]any)
	if !ok {
		return false
	}
	for key, value := range record {
		if key == "$and" || key == "$or" {
			children, ok := value.([]any)
			if !ok {
				continue
			}
			for _, child := range children {
				if filterUsesNonFilterableKey(child, nonFilterable) {
					return true
				}
			}
			continue
		}
		if !strings.HasPrefix(key, "$") && contains(nonFilterable, key) {
			return true
		}
	}
	return false
}

func distance(metric string, a, b []float64) float64 {
	if metric == "euclidean" {
		var sum float64
		for i := range a {
			d := a[i] - b[i]
			sum += d * d
		}
		return math.Sqrt(sum)
	}
	var dot, aa, bb float64
	for i := range a {
		dot += a[i] * b[i]
		aa += a[i] * a[i]
		bb += b[i] * b[i]
	}
	return 1 - dot/(math.Sqrt(aa)*math.Sqrt(bb))
}

var fieldOperators = map[string]struct{}{
	"$eq": {}, "$ne": {}, "$gt": {}, "$gte": {}, "$lt": {}, "$lte": {},
	"$in": {}, "$nin": {}, "$exists": {},
}

func validateQueryFilter(filter map[string]any) error {
	if filter == nil {
		return nil
	}
	return validateFilterNode(filter)
}

func validateFilterNode(filter map[string]any) error {
	if len(filter) == 0 {
		return ErrInvalid
	}
	if logical, hasAnd := filter["$and"]; hasAnd {
		if len(filter) != 1 {
			return ErrInvalid
		}
		return validateLogicalChildren(logical)
	}
	if logical, hasOr := filter["$or"]; hasOr {
		if len(filter) != 1 {
			return ErrInvalid
		}
		return validateLogicalChildren(logical)
	}
	for field, condition := range filter {
		if strings.HasPrefix(field, "$") {
			return ErrInvalid
		}
		if err := validateFieldCondition(condition); err != nil {
			return err
		}
	}
	return nil
}

func validateLogicalChildren(raw any) error {
	children, ok := asAnySlice(raw)
	if !ok || len(children) == 0 {
		return ErrInvalid
	}
	for _, child := range children {
		node, ok := child.(map[string]any)
		if !ok {
			return ErrInvalid
		}
		if err := validateFilterNode(node); err != nil {
			return err
		}
	}
	return nil
}

func validateFieldCondition(condition any) error {
	operators, isOperators := condition.(map[string]any)
	if !isOperators {
		if !validMetadataPrimitive(condition) {
			return ErrInvalid
		}
		return nil
	}
	if len(operators) == 0 {
		return ErrInvalid
	}
	for operator, raw := range operators {
		if _, supported := fieldOperators[operator]; !supported {
			return ErrInvalid
		}
		switch operator {
		case "$gt", "$gte", "$lt", "$lte":
			if _, ok := number(raw); !ok {
				return ErrInvalid
			}
		case "$in", "$nin":
			values, ok := asAnySlice(raw)
			if !ok || len(values) == 0 {
				return ErrInvalid
			}
			for _, value := range values {
				if !validMetadataPrimitive(value) {
					return ErrInvalid
				}
			}
		case "$exists":
			if _, ok := raw.(bool); !ok {
				return ErrInvalid
			}
		default:
			if !validMetadataPrimitive(raw) {
				return ErrInvalid
			}
		}
	}
	return nil
}

func matches(metadata, filter map[string]any) (bool, error) {
	if filter == nil {
		return true, nil
	}
	if err := validateFilterNode(filter); err != nil {
		return false, err
	}
	if raw, ok := filter["$and"]; ok {
		children, _ := asAnySlice(raw)
		for _, child := range children {
			matched, err := matches(metadata, child.(map[string]any))
			if err != nil || !matched {
				return matched, err
			}
		}
		return true, nil
	}
	if raw, ok := filter["$or"]; ok {
		children, _ := asAnySlice(raw)
		for _, child := range children {
			matched, err := matches(metadata, child.(map[string]any))
			if err != nil {
				return false, err
			}
			if matched {
				return true, nil
			}
		}
		return false, nil
	}
	for field, condition := range filter {
		got, exists := metadata[field]
		matched, err := matchesField(got, exists, condition)
		if err != nil || !matched {
			return matched, err
		}
	}
	return true, nil
}

func matchesField(got any, exists bool, condition any) (bool, error) {
	operators, isOperators := condition.(map[string]any)
	if !isOperators {
		return exists && scalarOrArrayEquals(got, condition), nil
	}
	for operator, want := range operators {
		var matched bool
		switch operator {
		case "$exists":
			matched = exists == want.(bool)
		case "$eq":
			matched = exists && scalarOrArrayEquals(got, want)
		case "$ne":
			matched = exists && scalarAndArrayNotEquals(got, want)
		case "$in", "$nin":
			if !exists {
				matched = false
				break
			}
			values, _ := asAnySlice(want)
			matched = scalarOrArrayIn(got, values)
			if operator == "$nin" {
				matched = !matched
			}
		case "$gt", "$gte", "$lt", "$lte":
			gotNumber, gotIsNumber := number(got)
			wantNumber, _ := number(want)
			if !exists || !gotIsNumber {
				matched = false
				break
			}
			switch operator {
			case "$gt":
				matched = gotNumber > wantNumber
			case "$gte":
				matched = gotNumber >= wantNumber
			case "$lt":
				matched = gotNumber < wantNumber
			case "$lte":
				matched = gotNumber <= wantNumber
			}
		default:
			return false, ErrInvalid
		}
		if !matched {
			return false, nil
		}
	}
	return true, nil
}

func scalarOrArrayEquals(got, want any) bool {
	if values, ok := asAnySlice(got); ok {
		for _, value := range values {
			if primitiveText(value) == primitiveText(want) {
				return true
			}
		}
		return false
	}
	return primitiveText(got) == primitiveText(want)
}

func scalarAndArrayNotEquals(got, want any) bool {
	return !scalarOrArrayEquals(got, want)
}

func scalarOrArrayIn(got any, wants []any) bool {
	for _, want := range wants {
		if scalarOrArrayEquals(got, want) {
			return true
		}
	}
	return false
}

func primitiveText(value any) string {
	if boolean, ok := value.(bool); ok {
		if boolean {
			return "true"
		}
		return "false"
	}
	if numeric, ok := number(value); ok {
		return jsNumberText(numeric)
	}
	return fmt.Sprint(value)
}

// jsNumberText implements the finite-number portion of ECMAScript's
// Number::toString algorithm. Vector requests are decoded with UseNumber to
// avoid an earlier precision loss, but the native TypeScript adapter receives
// JavaScript Numbers and binds String(value). Canonicalizing only the original
// JSON token (for example, keeping "1e3" or "-0") would therefore differ from
// native equality, $in and $nin behavior and from PostgreSQL JSONB text.
func jsNumberText(value float64) string {
	if value == 0 {
		// JavaScript String(-0) is "0".
		return "0"
	}

	sign := ""
	if value < 0 {
		sign = "-"
		value = -value
	}

	// FormatFloat's shortest round-tripping mantissa supplies the same binary64
	// significant digits. ECMAScript differs in when it chooses fixed versus
	// exponential notation, so render that policy explicitly below.
	scientific := strconv.FormatFloat(value, 'e', -1, 64)
	exponentAt := strings.IndexByte(scientific, 'e')
	if exponentAt < 0 {
		return sign + scientific
	}
	mantissa := scientific[:exponentAt]
	exponent, err := strconv.Atoi(scientific[exponentAt+1:])
	if err != nil {
		return sign + scientific
	}
	digits := strings.ReplaceAll(mantissa, ".", "")
	decimalPoint := exponent + 1
	digitCount := len(digits)

	var rendered string
	switch {
	case digitCount <= decimalPoint && decimalPoint <= 21:
		rendered = digits + strings.Repeat("0", decimalPoint-digitCount)
	case 0 < decimalPoint && decimalPoint <= 21:
		rendered = digits[:decimalPoint] + "." + digits[decimalPoint:]
	case -6 < decimalPoint && decimalPoint <= 0:
		rendered = "0." + strings.Repeat("0", -decimalPoint) + digits
	default:
		rendered = digits[:1]
		if digitCount > 1 {
			rendered += "." + digits[1:]
		}
		renderedExponent := decimalPoint - 1
		rendered += "e"
		if renderedExponent >= 0 {
			rendered += "+"
		}
		rendered += strconv.Itoa(renderedExponent)
	}
	return sign + rendered
}

func asAnySlice(value any) ([]any, bool) {
	if value == nil {
		return nil, false
	}
	typed := reflect.ValueOf(value)
	if typed.Kind() != reflect.Slice && typed.Kind() != reflect.Array {
		return nil, false
	}
	result := make([]any, typed.Len())
	for i := range result {
		result[i] = typed.Index(i).Interface()
	}
	return result, true
}

func number(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		parsed := float64(v)
		return parsed, !math.IsNaN(parsed) && !math.IsInf(parsed, 0)
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		parsed, err := v.Float64()
		return parsed, err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0)
	default:
		return 0, false
	}
}
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
