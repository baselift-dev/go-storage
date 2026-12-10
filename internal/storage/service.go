package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"path"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

var (
	ErrNotFound                = errors.New("not found")
	ErrExists                  = errors.New("already exists")
	ErrInvalidBucketName       = errors.New("bucket name invalid")
	ErrNotEmpty                = errors.New("bucket is not empty")
	ErrUnableToEmptyBucket     = errors.New("unable to empty the bucket because it contains too many objects")
	ErrSize                    = errors.New("file size limit exceeded")
	ErrMime                    = errors.New("mime type is not allowed")
	ErrPreconditionFailed      = errors.New("precondition failed")
	errPermissionProbeRollback = errors.New("rollback successful upload permission probe")
)

var allowedMimeTypePattern = regexp.MustCompile(`^(?:[a-zA-Z0-9+.-]+/[a-zA-Z0-9+.*-]+(?:;\s*charset=[a-zA-Z0-9-]+)?|\*)$`)
var validBucketNamePattern = regexp.MustCompile(`^[\w!.*'() &$@=;:+,?\-]+$`)

type Service struct {
	db                   *database.Pool
	blobs                blob.Store
	tenantID             string
	fileVersionSeparator bool
	tenantFileSizeLimit  *int64
	tenantDeleteLimit    *int
	emptyBucketMax       int
	reservedBucketSuffix string
	tusExpiry            time.Duration
	tusUploadSlots       chan struct{}
	events               LifecycleEventSink
}

// SetTenantLimits applies native control-plane ceilings to every upload and
// bulk delete served by this tenant-scoped service.
func (s *Service) SetTenantLimits(fileSizeLimit *int64, deleteObjectsLimit *int) {
	s.tenantFileSizeLimit = fileSizeLimit
	s.tenantDeleteLimit = deleteObjectsLimit
}

func (s *Service) TenantDeleteObjectsLimit() *int { return s.tenantDeleteLimit }

// SetTUSExpiry configures the fixed lifetime of resumable upload resources.
// Completed rows remain available for terminal retries until that deadline.
// Native Storage defaults this to one hour.
func (s *Service) SetTUSExpiry(expiry time.Duration) {
	if expiry > 0 {
		s.tusExpiry = expiry
	}
}

// SetTUSMaxConcurrentUploads bounds in-flight TUS PATCH/create-with-upload
// operations in this process. Tenant services share the same semaphore,
// matching native Storage's shared S3 TUS store.
func (s *Service) SetTUSMaxConcurrentUploads(limit int) {
	if limit > 0 {
		s.tusUploadSlots = make(chan struct{}, limit)
	}
}

// LifecycleEvent is the stable, queueable subset of Storage's lifecycle
// event payload. It deliberately keeps tenant data with the event so a
// detached worker never relies on process-local request state.
type LifecycleEvent struct {
	Type       string                    `json:"type"`
	TenantID   string                    `json:"tenantId"`
	BucketID   string                    `json:"bucketId"`
	BucketName string                    `json:"bucketName,omitempty"`
	BucketType string                    `json:"bucketType,omitempty"`
	Name       string                    `json:"name,omitempty"`
	Version    string                    `json:"version,omitempty"`
	Metadata   map[string]any            `json:"metadata,omitempty"`
	UploadType string                    `json:"uploadType,omitempty"`
	OldObject  *LifecycleObjectReference `json:"oldObject,omitempty"`
}

// LifecycleObjectReference identifies the source represented by an
// ObjectCreated:Move event. Native Storage nests this as payload.oldObject.
type LifecycleObjectReference struct {
	BucketID string `json:"bucketId"`
	Name     string `json:"name"`
	Version  string `json:"version,omitempty"`
}

// LifecycleEventSink is implemented by the queue package. Storage depends on
// this small interface rather than a concrete queue so the synchronous API
// remains usable when queueing is disabled.
type LifecycleEventSink interface {
	EnqueueLifecycle(context.Context, LifecycleEvent) error
}

// TransactionalLifecycleEventSink is optional. Queue implementations that
// support it persist an event in the same metadata transaction as the object
// change; other sinks retain the post-commit best-effort behaviour.
type TransactionalLifecycleEventSink interface {
	EnqueueLifecycleTx(context.Context, pgx.Tx, LifecycleEvent) (bool, error)
}

// ObjectDeleteEvent is a durable physical-version cleanup request. It is
// separate from lifecycle webhooks: overwrites must remove the previous blob
// even when no webhook endpoint is configured.
type ObjectDeleteEvent struct {
	TenantID string `json:"tenantId"`
	BucketID string `json:"bucketId"`
	Name     string `json:"name"`
	Version  string `json:"version"`
}

// TransactionalObjectDeleteSink lets the queue persist physical cleanup in
// the same PostgreSQL transaction that swaps/deletes object metadata.
type TransactionalObjectDeleteSink interface {
	EnqueueObjectDeleteTx(context.Context, pgx.Tx, ObjectDeleteEvent) (bool, error)
}

// ObjectDeleteSink is the post-commit counterpart used when pg-boss lives in
// a dedicated PostgreSQL database and cannot participate in the metadata
// transaction.
type ObjectDeleteSink interface {
	EnqueueObjectDelete(context.Context, ObjectDeleteEvent) (bool, error)
}

// BlobDeleteEvent is used for Go-private staging objects (for example TUS
// chunks) whose key does not follow the public object version layout.
type BlobDeleteEvent struct {
	TenantID string `json:"tenantId"`
	Key      string `json:"key"`
}

type TransactionalBlobDeleteSink interface {
	EnqueueBlobDeleteTx(context.Context, pgx.Tx, BlobDeleteEvent) (bool, error)
}

type BlobDeleteSink interface {
	EnqueueBlobDelete(context.Context, BlobDeleteEvent) (bool, error)
}

type EmptyBucketEvent struct {
	TenantID string
	BucketID string
	Before   time.Time
}

// EmptyBucketSink persists the recursive delete job used by native Storage.
// The bool reports whether the job was durably queued; disabled queue sinks
// return false so the service can complete the operation synchronously.
type EmptyBucketSink interface {
	EnqueueEmptyBucket(context.Context, EmptyBucketEvent) (bool, error)
}

type Bucket struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	Owner            *string   `json:"owner"`
	Public           bool      `json:"public"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
	FileSizeLimit    *int64    `json:"file_size_limit"`
	AllowedMimeTypes []string  `json:"allowed_mime_types"`
	Type             string    `json:"type,omitempty"`
}
type Object struct {
	ID           string         `json:"id"`
	BucketID     string         `json:"bucket_id"`
	Name         string         `json:"name"`
	Metadata     map[string]any `json:"metadata"`
	UserMetadata map[string]any `json:"user_metadata,omitempty"`
	Version      string         `json:"version"`
	CreatedAt    time.Time      `json:"created_at"`
	UpdatedAt    time.Time      `json:"updated_at"`
}

// S3ListEntry is an object or a delimiter-collapsed common prefix. The key is
// always the unencoded logical key; HTTP encoding is a presentation concern.
type S3ListEntry struct {
	Key      string
	Object   *Object
	IsPrefix bool
}

type CopyConditions struct {
	IfMatch           string
	IfNoneMatch       string
	IfModifiedSince   *time.Time
	IfUnmodifiedSince *time.Time
}

type ListBucketOptions struct {
	Search     string
	SortColumn string
	SortOrder  string
	Limit      *int
	Offset     *int
}

func New(db *database.Pool, blobs blob.Store, tenantID string, fileVersionSeparator ...bool) *Service {
	if tenantID == "" {
		tenantID = "storage-single-tenant"
	}
	separator := false
	if len(fileVersionSeparator) > 0 {
		separator = fileVersionSeparator[0]
	}
	return &Service{db: db, blobs: blobs, tenantID: tenantID, fileVersionSeparator: separator, emptyBucketMax: 200000, reservedBucketSuffix: "--table-s3", tusExpiry: time.Hour, tusUploadSlots: make(chan struct{}, 500)}
}

// Database exposes the scoped metadata pool for optional capability services.
// Callers must still establish their own request authorization before using it.
func (s *Service) Database() *database.Pool { return s.db }

// ForTenant reuses the physical blob store while pinning metadata and object
// keys to a tenant. In multitenant deployments each tenant normally supplies
// an independent database URL; the tenant prefix remains mandatory so object
// data stays isolated even when backends are shared.
func (s *Service) ForTenant(db *database.Pool, tenantID string) *Service {
	result := New(db, s.blobs, tenantID, s.fileVersionSeparator)
	result.events = s.events
	result.emptyBucketMax = s.emptyBucketMax
	result.reservedBucketSuffix = s.reservedBucketSuffix
	result.tusExpiry = s.tusExpiry
	result.tusUploadSlots = s.tusUploadSlots
	return result
}

func (s *Service) SetLifecycleEventSink(sink LifecycleEventSink) { s.events = sink }

func (s *Service) SetEmptyBucketMax(limit int) {
	if limit >= 0 {
		s.emptyBucketMax = limit
	}
}

func (s *Service) SetReservedBucketSuffix(suffix string) {
	if strings.TrimSpace(suffix) != "" {
		s.reservedBucketSuffix = suffix
	}
}

func (s *Service) emitLifecycle(ctx context.Context, event LifecycleEvent) error {
	if s.events == nil {
		return nil
	}
	event.TenantID = s.tenantID
	return s.events.EnqueueLifecycle(ctx, event)
}

func (s *Service) enqueueLifecycleTx(ctx context.Context, tx pgx.Tx, event LifecycleEvent) (bool, error) {
	sink, ok := s.events.(TransactionalLifecycleEventSink)
	if !ok {
		return false, nil
	}
	event.TenantID = s.tenantID
	return sink.EnqueueLifecycleTx(ctx, tx, event)
}

func (s *Service) enqueueObjectDeleteTx(ctx context.Context, tx pgx.Tx, event ObjectDeleteEvent) (bool, error) {
	sink, ok := s.events.(TransactionalObjectDeleteSink)
	if !ok {
		return false, nil
	}
	event.TenantID = s.tenantID
	return sink.EnqueueObjectDeleteTx(ctx, tx, event)
}

func (s *Service) enqueueObjectDelete(ctx context.Context, event ObjectDeleteEvent) (bool, error) {
	sink, ok := s.events.(ObjectDeleteSink)
	if !ok {
		return false, nil
	}
	event.TenantID = s.tenantID
	return sink.EnqueueObjectDelete(ctx, event)
}

func (s *Service) enqueueBlobDeleteTx(ctx context.Context, tx pgx.Tx, key string) (bool, error) {
	sink, ok := s.events.(TransactionalBlobDeleteSink)
	if !ok {
		return false, nil
	}
	return sink.EnqueueBlobDeleteTx(ctx, tx, BlobDeleteEvent{TenantID: s.tenantID, Key: key})
}

func (s *Service) enqueueBlobDelete(ctx context.Context, key string) (bool, error) {
	sink, ok := s.events.(BlobDeleteSink)
	if !ok {
		return false, nil
	}
	return sink.EnqueueBlobDelete(ctx, BlobDeleteEvent{TenantID: s.tenantID, Key: key})
}

func (s *Service) enqueueBlobDeletes(ctx context.Context, keys []string) (bool, error) {
	if len(keys) == 0 {
		return true, nil
	}
	allQueued := true
	for _, key := range keys {
		queued, err := s.enqueueBlobDelete(ctx, key)
		if err != nil {
			return false, err
		}
		allQueued = allQueued && queued
	}
	return allQueued, nil
}

// lockObjectTx uses the same DJB2-xor advisory-lock key as native Storage's
// hashStringToInt(`${bucket}/${name}`). This serializes Go and native writers
// during a rolling takeover, including the no-existing-row insert race.
func lockObjectTx(ctx context.Context, tx pgx.Tx, bucket, name string) error {
	hash := uint32(5381)
	for _, unit := range utf16.Encode([]rune(bucket + "/" + name)) {
		hash = (hash * 33) ^ uint32(unit)
	}
	_, err := tx.Exec(ctx, `select pg_advisory_xact_lock($1)`, int64(hash))
	return err
}

// resetRoleForInternalWork ends the caller's SET LOCAL ROLE while retaining
// the surrounding transaction and its request.jwt.claims GUC. Most call sites
// use it only after authorization; DeleteBucket temporarily restores the
// caller role after its native-compatible superuser consistency check.
// pg-boss is intentionally not granted to anon/authenticated roles.
func resetRoleForInternalWork(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `reset role`)
	return err
}

// setRoleForCallerWork restores the JWT-mapped role after a short internal
// consistency check. WithScope already validates that the role is a legal
// PostgreSQL identifier; Identifier quoting keeps this helper safe on its own.
func setRoleForCallerWork(ctx context.Context, tx pgx.Tx, role string) error {
	if role == "" || role == "service_role" {
		return nil
	}
	_, err := tx.Exec(ctx, "set local role "+pgx.Identifier{role}.Sanitize())
	return err
}

func (s *Service) Key(bucket, name, version string) string {
	key := s.tenantID + "/" + bucket + "/" + name
	if version == "" {
		return key
	}
	if s.fileVersionSeparator {
		return key + "-$v-" + version
	}
	return key + "/" + version
}

func (s *Service) CreateBucket(ctx context.Context, claims auth.Claims, bucket Bucket) error {
	if bucket.ID == "" {
		bucket.ID = bucket.Name
	}
	if bucket.Name == "" || bucket.ID == "" {
		return fmt.Errorf("bucket name is required")
	}
	if strings.TrimSpace(bucket.Name) != bucket.Name || len(bucket.Name) > 100 || !validBucketNamePattern.MatchString(bucket.Name) || strings.HasSuffix(bucket.Name, s.reservedBucketSuffix) {
		return ErrInvalidBucketName
	}
	if bucket.Type == "" {
		bucket.Type = "STANDARD"
	}
	if bucket.Type != "STANDARD" {
		return fmt.Errorf("unsupported bucket type %q", bucket.Type)
	}
	if err := s.validateBucketConfiguration(bucket.FileSizeLimit, bucket.AllowedMimeTypes); err != nil {
		return err
	}
	queued := false
	ownerUUID := nullableOwnerUUID(claims.Sub)
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "insert into storage.buckets (id,name,public,file_size_limit,allowed_mime_types,owner,owner_id,type) values ($1,$2,$3,$4,$5,$6,$7,$8::storage.BucketType)", bucket.ID, bucket.Name, bucket.Public, bucket.FileSizeLimit, bucket.AllowedMimeTypes, ownerUUID, claims.Sub, bucket.Type)
		if err != nil {
			return normalizeError(err)
		}
		if err := resetRoleForInternalWork(ctx, tx); err != nil {
			return err
		}
		var queueErr error
		queued, queueErr = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{Type: "Bucket:Created", BucketID: bucket.ID, BucketName: bucket.Name, BucketType: "STANDARD"})
		return queueErr
	})
	if err == nil && !queued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: "Bucket:Created", BucketID: bucket.ID, BucketName: bucket.Name, BucketType: "STANDARD"}); queueErr != nil {
			return fmt.Errorf("bucket was created but lifecycle enqueue failed: %w", queueErr)
		}
	}
	return err
}

func (s *Service) GetBucket(ctx context.Context, claims auth.Claims, id string) (Bucket, error) {
	var bucket Bucket
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		return scanBucket(tx.QueryRow(ctx, "select id,name,owner::text,public,created_at,updated_at,file_size_limit,allowed_mime_types,type::text from storage.buckets where id=$1", id), &bucket)
	})
	return bucket, normalizeError(err)
}

// IsBucketPublic is the small superuser lookup used by Storage's canonical
// GET/HEAD route. Native Storage decides whether authentication is required
// from the bucket before it evaluates object RLS; doing the same also permits
// a missing or invalid JWT for public objects without leaking private rows.
func (s *Service) IsBucketPublic(ctx context.Context, id string) (bool, error) {
	var public bool
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, "select public from storage.buckets where id=$1", id).Scan(&public)
	})
	return public, normalizeError(err)
}

// getBucketConfigForUpload matches native Storage's upload path: limits and
// MIME configuration are internal metadata, while authorization is decided by
// the caller-scoped storage.objects mutation (or CheckUploadPermission probe).
func (s *Service) getBucketConfigForUpload(ctx context.Context, id string) (Bucket, error) {
	var bucket Bucket
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return scanBucket(tx.QueryRow(ctx, "select id,name,owner::text,public,created_at,updated_at,file_size_limit,allowed_mime_types,type::text from storage.buckets where id=$1", id), &bucket)
	})
	return bucket, normalizeError(err)
}

func (s *Service) ListBuckets(ctx context.Context, claims auth.Claims) ([]Bucket, error) {
	return s.ListBucketsPage(ctx, claims, ListBucketOptions{})
}

func (s *Service) ListBucketsPage(ctx context.Context, claims auth.Claims, options ListBucketOptions) ([]Bucket, error) {
	if options.SortColumn != "" && options.SortColumn != "id" && options.SortColumn != "name" && options.SortColumn != "created_at" && options.SortColumn != "updated_at" {
		return nil, fmt.Errorf("invalid bucket sort column")
	}
	if options.SortOrder == "" {
		options.SortOrder = "asc"
	}
	if options.SortOrder != "asc" && options.SortOrder != "desc" {
		return nil, fmt.Errorf("invalid bucket sort order")
	}
	if options.Limit != nil && *options.Limit < 1 {
		return nil, fmt.Errorf("bucket list limit must be positive")
	}
	if options.Offset != nil && *options.Offset < 0 {
		return nil, fmt.Errorf("bucket list offset must be non-negative")
	}
	buckets := make([]Bucket, 0)
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		query := "select id,name,owner::text,public,created_at,updated_at,file_size_limit,allowed_mime_types,type::text from storage.buckets"
		args := make([]any, 0, 3)
		if options.Search != "" {
			args = append(args, "%"+escapeLike(options.Search)+"%")
			query += fmt.Sprintf(" where name ilike $%d escape '\\'", len(args))
		}
		if options.SortColumn != "" {
			query += " order by " + options.SortColumn + " " + options.SortOrder
		}
		if options.Limit != nil {
			args = append(args, *options.Limit)
			query += fmt.Sprintf(" limit $%d", len(args))
		}
		if options.Offset != nil {
			args = append(args, *options.Offset)
			query += fmt.Sprintf(" offset $%d", len(args))
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var b Bucket
			if err := scanBucket(rows, &b); err != nil {
				return err
			}
			buckets = append(buckets, b)
		}
		return rows.Err()
	})
	return buckets, normalizeError(err)
}

func (s *Service) Upload(ctx context.Context, claims auth.Claims, bucket, name string, body io.Reader, size int64, contentType, cacheControl string, upsert bool) (Object, error) {
	return s.UploadWithUserMetadata(ctx, claims, bucket, name, body, size, contentType, cacheControl, upsert, nil)
}

// UploadWithUserMetadata authorizes and commits custom metadata atomically
// with the object row, avoiding a partially-successful follow-up UPDATE.
func (s *Service) UploadWithUserMetadata(ctx context.Context, claims auth.Claims, bucket, name string, body io.Reader, size int64, contentType, cacheControl string, upsert bool, userMetadata map[string]any) (Object, error) {
	return s.UploadWithUserAndObjectMetadata(ctx, claims, bucket, name, body, size, contentType, cacheControl, upsert, userMetadata, nil)
}

// UploadWithUserAndObjectMetadata keeps custom user metadata separate from the
// allow-listed renderer metadata maintained by Storage itself.
func (s *Service) UploadWithUserAndObjectMetadata(ctx context.Context, claims auth.Claims, bucket, name string, body io.Reader, size int64, contentType, cacheControl string, upsert bool, userMetadata, objectMetadata map[string]any) (Object, error) {
	return s.uploadWithVersion(ctx, claims, bucket, name, body, size, contentType, cacheControl, upsert, userMetadata, objectMetadata, "", "standard", true, "")
}

func (s *Service) uploadWithVersion(ctx context.Context, claims auth.Claims, bucket, name string, body io.Reader, size int64, contentType, cacheControl string, upsert bool, userMetadata, extraObjectMetadata map[string]any, requestedVersion, uploadType string, cleanupOnError bool, lifecycleType string) (Object, error) {
	if err := ValidateObjectName(name); err != nil {
		return Object{}, err
	}
	emptyFolder := IsEmptyFolderPlaceholder(name)
	if emptyFolder && size > 0 {
		return Object{}, ErrSize
	}
	if s.tenantFileSizeLimit != nil && size >= 0 && size > *s.tenantFileSizeLimit {
		return Object{}, ErrSize
	}
	if contentType == "" {
		contentType = mime.TypeByExtension(path.Ext(name))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	bucketConfig, err := s.getBucketConfigForUpload(ctx, bucket)
	if err != nil {
		return Object{}, err
	}
	limit := effectiveFileSizeLimit(s.tenantFileSizeLimit, bucketConfig.FileSizeLimit)
	if emptyFolder {
		zero := int64(0)
		limit = &zero
	}
	if limit != nil && size >= 0 && size > *limit {
		return Object{}, ErrSize
	}
	if !emptyFolder && !mimeTypeAllowed(contentType, bucketConfig.AllowedMimeTypes) {
		return Object{}, ErrMime
	}
	if err := s.CheckUploadPermission(ctx, claims, bucket, name, claims.Sub, upsert, contentType, size, userMetadata); err != nil {
		return Object{}, err
	}
	body, err = enforceEmptyFolderBody(name, body, size)
	if err != nil {
		return Object{}, err
	}
	version := requestedVersion
	if version == "" {
		version = uuid.NewString()
	}
	key := s.Key(bucket, name, version)
	reader, counter := limitUploadReader(body, size, limit)
	etag, err := s.blobs.Put(ctx, key, reader, size, contentType, map[string]string{"version": version})
	if err != nil {
		if cleanupOnError {
			_ = s.blobs.Delete(ctx, key)
		}
		return Object{}, fmt.Errorf("write object data: %w", err)
	}
	actualSize := counter.n
	if size >= 0 {
		if actualSize != size {
			if cleanupOnError {
				_ = s.blobs.Delete(ctx, key)
			}
			return Object{}, fmt.Errorf("content length does not match body")
		}
		var extra [1]byte
		if n, readErr := body.Read(extra[:]); n != 0 || (readErr != nil && readErr != io.EOF) {
			if cleanupOnError {
				_ = s.blobs.Delete(ctx, key)
			}
			if readErr != nil && readErr != io.EOF {
				return Object{}, readErr
			}
			return Object{}, fmt.Errorf("content length does not match body")
		}
	} else {
		size = actualSize
		if err := s.CheckUploadPermission(ctx, claims, bucket, name, claims.Sub, upsert, contentType, size, userMetadata); err != nil {
			if cleanupOnError {
				_ = s.blobs.Delete(ctx, key)
			}
			return Object{}, err
		}
	}
	if limit != nil && size > *limit {
		if cleanupOnError {
			_ = s.blobs.Delete(ctx, key)
		}
		return Object{}, ErrSize
	}
	metadata := uploadedObjectMetadata(size, contentType, cacheControl, etag)
	if xRobotsTag, ok := extraObjectMetadata["xRobotsTag"].(string); ok && xRobotsTag != "" {
		metadata["xRobotsTag"] = xRobotsTag
	}
	metadataBytes, _ := json.Marshal(metadata)
	var userMetadataBytes []byte
	if userMetadata != nil {
		userMetadataBytes, err = json.Marshal(userMetadata)
		if err != nil {
			if cleanupOnError {
				_ = s.blobs.Delete(ctx, key)
			}
			return Object{}, err
		}
	}
	var object Object
	queued := false
	cleanupQueued := false
	previousVersion := ""
	destinationExisted := false
	ownerUUID := nullableOwnerUUID(claims.Sub)
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := lockObjectTx(ctx, tx, bucket, name); err != nil {
			return err
		}
		var row pgx.Row
		if upsert {
			// Read the previous version and perform the upsert in one round trip.
			// The advisory lock above preserves native writer ordering; the
			// MATERIALIZED CTE keeps the old version available for cleanup while
			// the upsert returns the committed row.
			if userMetadata != nil {
				row = tx.QueryRow(ctx, `
					with previous as materialized (
						select version from storage.objects where bucket_id=$1 and name=$2 for update
					), upserted as (
						insert into storage.objects (bucket_id,name,metadata,user_metadata,version,owner,owner_id)
						values($1,$2,$3,$4,$5,$6,$7)
						on conflict(bucket_id,name) do update set
						  metadata=excluded.metadata,user_metadata=excluded.user_metadata,
						  version=excluded.version,updated_at=now(),owner=excluded.owner,owner_id=excluded.owner_id
						returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at
					)
					select upserted.id,upserted.bucket_id,upserted.name,upserted.metadata,
					       upserted.user_metadata,upserted.version,upserted.created_at,upserted.updated_at,
					       previous.version
					from upserted left join previous on true`,
					bucket, name, metadataBytes, userMetadataBytes, version, ownerUUID, claims.Sub)
			} else {
				row = tx.QueryRow(ctx, `
					with previous as materialized (
						select version from storage.objects where bucket_id=$1 and name=$2 for update
					), upserted as (
						insert into storage.objects (bucket_id,name,metadata,version,owner,owner_id)
						values($1,$2,$3,$4,$5,$6)
						on conflict(bucket_id,name) do update set
						  metadata=excluded.metadata,version=excluded.version,
						  updated_at=now(),owner=excluded.owner,owner_id=excluded.owner_id
						returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at
					)
					select upserted.id,upserted.bucket_id,upserted.name,upserted.metadata,
					       upserted.user_metadata,upserted.version,upserted.created_at,upserted.updated_at,
					       previous.version
					from upserted left join previous on true`,
					bucket, name, metadataBytes, version, ownerUUID, claims.Sub)
			}
			previous, err := scanObjectWithPrevious(row, &object)
			if err != nil {
				return err
			}
			destinationExisted = previous.Valid
			if destinationExisted {
				previousVersion = previous.String
			}
		} else {
			row = tx.QueryRow(ctx, `
				insert into storage.objects (bucket_id,name,metadata,user_metadata,version,owner,owner_id)
				values($1,$2,$3,$4,$5,$6,$7)
				returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at`,
				bucket, name, metadataBytes, userMetadataBytes, version, ownerUUID, claims.Sub)
			if err := scanObject(row, &object); err != nil {
				return err
			}
		}
		if destinationExisted && previousVersion != "" && previousVersion != object.Version {
			var cleanupErr error
			cleanupQueued, cleanupErr = s.enqueueObjectDeleteTx(ctx, tx, ObjectDeleteEvent{BucketID: bucket, Name: name, Version: previousVersion})
			if cleanupErr != nil {
				return cleanupErr
			}
		}
		eventType := lifecycleType
		if eventType == "" {
			eventType = "ObjectCreated:Post"
			if upsert && destinationExisted {
				eventType = "ObjectCreated:Put"
			}
		}
		var queueErr error
		queued, queueErr = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{Type: eventType, BucketID: bucket, Name: name, Version: object.Version, Metadata: object.Metadata, UploadType: uploadType})
		return queueErr
	})
	if err != nil {
		normalized := normalizeError(err)
		committed, found, lookupErr := s.findObjectSuper(ctx, bucket, name)
		if lookupErr == nil && found && committed.Version == version {
			return committed, nil
		}
		// A failed fact lookup leaves the DB outcome unknown. Preserve the
		// candidate blob; deleting it could corrupt a committed metadata row.
		if cleanupOnError && lookupErr == nil {
			_ = s.blobs.Delete(ctx, key)
		}
		return Object{}, normalized
	}
	if destinationExisted && previousVersion != "" && previousVersion != object.Version && !cleanupQueued {
		var queueErr error
		cleanupQueued, queueErr = s.enqueueObjectDelete(ctx, ObjectDeleteEvent{BucketID: bucket, Name: name, Version: previousVersion})
		if queueErr != nil {
			return Object{}, fmt.Errorf("object was committed but previous-version cleanup enqueue failed: %w", queueErr)
		}
	}
	if !queued {
		eventType := lifecycleType
		if eventType == "" {
			eventType = "ObjectCreated:Post"
			if upsert && destinationExisted {
				eventType = "ObjectCreated:Put"
			}
		}
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: eventType, BucketID: bucket, Name: name, Version: object.Version, Metadata: object.Metadata, UploadType: uploadType}); queueErr != nil {
			return Object{}, fmt.Errorf("object was committed but lifecycle enqueue failed: %w", queueErr)
		}
	}
	if destinationExisted && previousVersion != object.Version && !cleanupQueued {
		_ = s.blobs.Delete(ctx, s.Key(bucket, name, previousVersion))
	}
	return object, nil
}

func (s *Service) findObjectSuper(ctx context.Context, bucket, name string) (Object, bool, error) {
	var object Object
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return scanObject(tx.QueryRow(ctx, `
			select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at
			from storage.objects where bucket_id=$1 and name=$2`, bucket, name), &object)
	})
	if errors.Is(normalizeError(err), ErrNotFound) {
		return Object{}, false, nil
	}
	if err != nil {
		return Object{}, false, normalizeError(err)
	}
	return object, true, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.n += int64(n)
	return n, err
}

func limitUploadReader(body io.Reader, declared int64, limit *int64) (io.Reader, *countingReader) {
	reader := body
	if declared < 0 && limit != nil && *limit < int64(^uint64(0)>>1) {
		reader = &io.LimitedReader{R: body, N: *limit + 1}
	}
	counter := &countingReader{r: reader}
	return counter, counter
}

func effectiveFileSizeLimit(tenant, bucket *int64) *int64 {
	if tenant == nil {
		return bucket
	}
	if bucket == nil {
		return tenant
	}
	value := *tenant
	if *bucket < value {
		value = *bucket
	}
	return &value
}

func (s *Service) validateBucketConfiguration(fileSizeLimit *int64, allowedMimeTypes []string) error {
	if fileSizeLimit != nil {
		if *fileSizeLimit < 0 {
			return fmt.Errorf("file_size_limit must be non-negative")
		}
		if s.tenantFileSizeLimit != nil && *fileSizeLimit > *s.tenantFileSizeLimit {
			return ErrSize
		}
	}
	for _, allowed := range allowedMimeTypes {
		if len(allowed) > 1000 || !allowedMimeTypePattern.MatchString(allowed) {
			return fmt.Errorf("invalid mime type %q", allowed)
		}
	}
	return nil
}

func (s *Service) ListObjects(ctx context.Context, claims auth.Claims, bucket, prefix string, limit int) ([]Object, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	objects := []Object{}
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at from storage.objects where bucket_id=$1 and name like $2 escape '\\' order by name limit $3", bucket, escapeLike(prefix)+"%", limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var object Object
			if err := scanObject(rows, &object); err != nil {
				return err
			}
			objects = append(objects, object)
		}
		return rows.Err()
	})
	return objects, normalizeError(err)
}

// ListS3ObjectsPage applies the S3 cursor and delimiter before LIMIT. This is
// intentionally a keyset query: an offset or an in-memory slice of the first
// 1000 rows cannot make progress through a large bucket, and collapsing a
// delimiter after LIMIT can repeat a common prefix on every page.
func (s *Service) ListS3ObjectsPage(ctx context.Context, claims auth.Claims, bucket, prefix, delimiter, after string, limit int) ([]S3ListEntry, bool, error) {
	if limit < 0 || limit > 1000 {
		limit = 1000
	}
	// Native verifies existence as an internal lookup, then lets the object
	// query itself enforce caller RLS. Preserve that distinction so a missing
	// bucket is not reported as a successful empty listing.
	if _, err := s.getBucketConfigForUpload(ctx, bucket); err != nil {
		return nil, false, err
	}
	if limit == 0 {
		return []S3ListEntry{}, false, nil
	}
	entries := make([]S3ListEntry, 0, limit+1)
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var rows pgx.Rows
		var err error
		if delimiter == "" {
			rows, err = tx.Query(ctx, `
				select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at,name,false
				from storage.objects
				where bucket_id=$1 and name like $2 escape '\' and name collate "C" > $3 collate "C"
				order by name collate "C"
				limit $4`, bucket, escapeLike(prefix)+"%", after, limit+1)
		} else {
			rows, err = tx.Query(ctx, `
			with projected as (
				select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at,
					case
						when $4 <> '' and strpos(substr(name, char_length($2) + 1), $4) > 0 then
							$2 || substr(
								substr(name, char_length($2) + 1), 1,
								strpos(substr(name, char_length($2) + 1), $4) + char_length($4) - 1
							)
						else name
					end as entry_key,
					($4 <> '' and strpos(substr(name, char_length($2) + 1), $4) > 0) as is_prefix
				from storage.objects
				where bucket_id=$1 and name like $5 escape '\'
			), ranked as (
				select *, row_number() over (partition by entry_key order by name collate "C") as entry_rank
				from projected
			)
			select id,bucket_id,name,metadata,user_metadata,version,created_at,updated_at,entry_key,is_prefix
			from ranked
			where entry_rank=1 and entry_key collate "C" > $3 collate "C"
			order by entry_key collate "C"
			limit $6`, bucket, prefix, after, delimiter, escapeLike(prefix)+"%", limit+1)
		}
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var object Object
			var key string
			var isPrefix bool
			var raw, userRaw []byte
			var version pgtype.Text
			var createdAt, updatedAt pgtype.Timestamptz
			if err := rows.Scan(&object.ID, &object.BucketID, &object.Name, &raw, &userRaw, &version, &createdAt, &updatedAt, &key, &isPrefix); err != nil {
				return err
			}
			if version.Valid {
				object.Version = version.String
			}
			if createdAt.Valid {
				object.CreatedAt = createdAt.Time
			}
			if updatedAt.Valid {
				object.UpdatedAt = updatedAt.Time
			}
			entry := S3ListEntry{Key: key, IsPrefix: isPrefix}
			if !isPrefix {
				object.Metadata = map[string]any{}
				if len(raw) > 0 && string(raw) != "null" {
					if err := json.Unmarshal(raw, &object.Metadata); err != nil {
						return err
					}
				}
				object.UserMetadata = map[string]any{}
				if len(userRaw) > 0 && string(userRaw) != "null" {
					if err := json.Unmarshal(userRaw, &object.UserMetadata); err != nil {
						return err
					}
				}
				entry.Object = &object
			}
			entries = append(entries, entry)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, false, normalizeError(err)
	}
	hasNext := len(entries) > limit
	if hasNext {
		entries = entries[:limit]
	}
	return entries, hasNext, nil
}

func (s *Service) UpdateBucket(ctx context.Context, claims auth.Claims, id string, public *bool, fileSizeLimit *int64, updateFileSize bool, allowedMimeTypes []string, updateMime bool) error {
	if !updateFileSize && !updateMime && public == nil {
		return fmt.Errorf("no content provided")
	}
	if updateFileSize || updateMime {
		if err := s.validateBucketConfiguration(fileSizeLimit, allowedMimeTypes); err != nil {
			return err
		}
	}
	return s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		command, err := tx.Exec(ctx, "update storage.buckets set public=coalesce($2,public), file_size_limit=case when $3 then $4 else file_size_limit end, allowed_mime_types=case when $5 then $6 else allowed_mime_types end, updated_at=now() where id=$1", id, public, updateFileSize, fileSizeLimit, updateMime, allowedMimeTypes)
		if err != nil {
			return err
		}
		if command.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (s *Service) DeleteBucket(ctx context.Context, claims auth.Claims, id string) error {
	queued := false
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		// Match native Storage's ordering: lock and inspect the bucket as the
		// connection owner so caller RLS cannot hide child rows, then perform the
		// actual DELETE under the caller role. The bucket row lock also conflicts
		// with FK key-share locks from concurrent child inserts.
		if err := resetRoleForInternalWork(ctx, tx); err != nil {
			return err
		}
		var lockedID string
		if err := tx.QueryRow(ctx, `select id from storage.buckets where id=$1 for update`, id).Scan(&lockedID); err != nil {
			return err
		}
		// Completed TUS rows are retry bookkeeping, not live bucket content.
		// Finalization removes their staging chunks before setting completed_at,
		// so only chunk-free rows are safe to discard here. A malformed completed
		// row with residual chunks remains visible to the child check and blocks
		// deletion rather than orphaning its staging blobs.
		if _, err := tx.Exec(ctx, `
			delete from storage.tus_uploads upload
			where upload.bucket_id=$1
			  and upload.completed_at is not null
			  and not exists (
				select 1 from storage.tus_upload_chunks chunk where chunk.upload_id=upload.id
			  )`, id); err != nil {
			return err
		}
		var hasChildren bool
		if err := tx.QueryRow(ctx, `
			select exists(select 1 from storage.objects where bucket_id=$1)
			    or exists(select 1 from storage.tus_uploads where bucket_id=$1)
			    or exists(select 1 from storage.s3_multipart_uploads where bucket_id=$1)`, id).Scan(&hasChildren); err != nil {
			return err
		}
		if hasChildren {
			return ErrNotEmpty
		}
		if err := setRoleForCallerWork(ctx, tx, claims.Role); err != nil {
			return err
		}
		command, err := tx.Exec(ctx, "delete from storage.buckets where id=$1", id)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23503" {
				return ErrNotEmpty
			}
			return err
		}
		if command.RowsAffected() == 0 {
			return ErrNotFound
		}
		if err := resetRoleForInternalWork(ctx, tx); err != nil {
			return err
		}
		var queueErr error
		queued, queueErr = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{Type: "Bucket:Deleted", BucketID: id, BucketType: "STANDARD"})
		return queueErr
	})
	if err == nil && !queued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: "Bucket:Deleted", BucketID: id, BucketType: "STANDARD"}); queueErr != nil {
			return fmt.Errorf("bucket was deleted but lifecycle enqueue failed: %w", queueErr)
		}
	}
	return err
}

func (s *Service) EmptyBucket(ctx context.Context, claims auth.Claims, id string) error {
	before := time.Now().UTC()
	hasObjects := false
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var bucketID string
		if err := tx.QueryRow(ctx, `select id from storage.buckets where id=$1`, id).Scan(&bucketID); err != nil {
			return err
		}
		var count int
		if err := tx.QueryRow(ctx, `
select count(*)::int
from (
  select 1 from storage.objects where bucket_id=$1 limit $2
) visible_objects`, id, s.emptyBucketMax+1).Scan(&count); err != nil {
			return err
		}
		if count > s.emptyBucketMax {
			return ErrUnableToEmptyBucket
		}
		var firstName string
		err := tx.QueryRow(ctx, `
select name from storage.objects
where bucket_id=$1 and created_at < $2
order by created_at,id
limit 1`, id, before).Scan(&firstName)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		hasObjects = true
		if _, err := tx.Exec(ctx, `savepoint storage_empty_bucket_permission_probe`); err != nil {
			return err
		}
		if command, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1 and name=$2`, id, firstName); err != nil {
			return err
		} else if command.RowsAffected() == 0 {
			return ErrNotFound
		}
		if _, err := tx.Exec(ctx, `rollback to savepoint storage_empty_bucket_permission_probe`); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `release savepoint storage_empty_bucket_permission_probe`)
		return err
	})
	if err != nil {
		return normalizeError(err)
	}
	if !hasObjects {
		return nil
	}
	if sink, ok := s.events.(EmptyBucketSink); ok {
		queued, err := sink.EnqueueEmptyBucket(ctx, EmptyBucketEvent{TenantID: s.tenantID, BucketID: id, Before: before})
		if err != nil {
			return err
		}
		if queued {
			return nil
		}
	}
	return s.emptyBucketSynchronously(ctx, claims, id, before)
}

func (s *Service) emptyBucketSynchronously(ctx context.Context, claims auth.Claims, id string, before time.Time) error {
	for {
		names := make([]string, 0, 500)
		err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
select name from storage.objects
where bucket_id=$1 and created_at < $2
order by created_at,id
limit 500`, id, before)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var name string
				if err := rows.Scan(&name); err != nil {
					return err
				}
				names = append(names, name)
			}
			return rows.Err()
		})
		if err != nil {
			return normalizeError(err)
		}
		if len(names) == 0 {
			return nil
		}
		for _, name := range names {
			if err := s.DeleteObject(ctx, claims, id, name); err != nil {
				return err
			}
		}
	}
}

func (s *Service) GetObject(ctx context.Context, claims auth.Claims, bucket, name string, allowPublic bool) (Object, io.ReadCloser, int64, string, error) {
	object, err := s.authorizeObjectRead(ctx, claims, bucket, name, allowPublic)
	if err != nil {
		return Object{}, nil, 0, "", err
	}
	body, info, err := s.blobs.Get(ctx, s.Key(bucket, name, object.Version))
	if err != nil {
		return Object{}, nil, 0, "", fmt.Errorf("read object data: %w", err)
	}
	return object, body, info.Size, info.ContentType, nil
}

// GetObjectMetadata authorizes an object read without opening its blob. Image
// rendering uses a short-lived signed source URL for imgproxy, so opening the
// same backend object in the API first would double every transformed read.
func (s *Service) GetObjectMetadata(ctx context.Context, claims auth.Claims, bucket, name string, allowPublic bool) (Object, error) {
	return s.authorizeObjectRead(ctx, claims, bucket, name, allowPublic)
}

func (s *Service) authorizeObjectRead(ctx context.Context, claims auth.Claims, bucket, name string, allowPublic bool) (Object, error) {
	var object Object
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		if allowPublic {
			var public bool
			if err := tx.QueryRow(ctx, "select public from storage.buckets where id=$1", bucket).Scan(&public); err != nil {
				return normalizeError(err)
			}
			if !public {
				return ErrNotFound
			}
		}
		return scanObject(tx.QueryRow(ctx, "select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at from storage.objects where bucket_id=$1 and name=$2", bucket, name), &object)
	})
	if err != nil {
		return Object{}, normalizeError(err)
	}
	return object, nil
}

// AuthorizeObjectRead performs only the caller-scoped metadata lookup used by
// signed-URL minting. It never opens the physical blob and never bypasses RLS.
func (s *Service) AuthorizeObjectRead(ctx context.Context, claims auth.Claims, bucket, name string) (Object, error) {
	return s.authorizeObjectRead(ctx, claims, bucket, name, false)
}

// AuthorizeObjectReads performs one caller-scoped metadata query for a batch
// of object names. PostgreSQL/RLS decides which rows are visible. The returned
// slice contains each matching database row once and deliberately does not
// preserve request order or duplicate request names; callers can project it
// back onto their original input when constructing per-path responses.
func (s *Service) AuthorizeObjectReads(ctx context.Context, claims auth.Claims, bucket string, names []string) ([]Object, error) {
	objects := make([]Object, 0, len(names))
	if len(names) == 0 {
		return objects, nil
	}
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at
			from storage.objects
			where bucket_id=$1 and name=any($2::text[])`, bucket, names)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var object Object
			if err := scanObject(rows, &object); err != nil {
				return err
			}
			objects = append(objects, object)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, normalizeError(err)
	}
	return objects, nil
}

// ExistingObjectNamesSuper is used only to produce the native S3 multi-delete
// distinction between an idempotently missing key and an existing row hidden
// by the caller's RLS policy. Callers must first attempt the scoped delete and
// must not expose metadata beyond the returned names.
func (s *Service) ExistingObjectNamesSuper(ctx context.Context, bucket string, names []string) (map[string]struct{}, error) {
	existing := make(map[string]struct{})
	if len(names) == 0 {
		return existing, nil
	}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select name from storage.objects where bucket_id=$1 and name=any($2::text[])`, bucket, names)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				return err
			}
			existing[name] = struct{}{}
		}
		return rows.Err()
	})
	return existing, err
}

func (s *Service) BucketExistsSuper(ctx context.Context, bucket string) (bool, error) {
	var exists bool
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists(select 1 from storage.buckets where id=$1)`, bucket).Scan(&exists)
	})
	return exists, err
}

// CheckUploadPermission executes the real metadata mutation shape under the
// caller's RLS role, then deliberately rolls it back. This mirrors native
// uploader.canUpload without touching the physical object backend.
func (s *Service) CheckUploadPermission(ctx context.Context, claims auth.Claims, bucket, name, owner string, upsert bool, contentType string, size int64, userMetadata map[string]any) error {
	if err := ValidateObjectName(name); err != nil {
		return err
	}
	emptyFolder := IsEmptyFolderPlaceholder(name)
	if emptyFolder && size > 0 {
		return ErrSize
	}
	if s.tenantFileSizeLimit != nil && size >= 0 && size > *s.tenantFileSizeLimit {
		return ErrSize
	}
	bucketConfig, err := s.getBucketConfigForUpload(ctx, bucket)
	if err != nil {
		return err
	}
	limit := effectiveFileSizeLimit(s.tenantFileSizeLimit, bucketConfig.FileSizeLimit)
	if emptyFolder {
		zero := int64(0)
		limit = &zero
	}
	if limit != nil && size >= 0 && size > *limit {
		return ErrSize
	}
	if contentType == "" {
		contentType = mime.TypeByExtension(path.Ext(name))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if !emptyFolder && !mimeTypeAllowed(contentType, bucketConfig.AllowedMimeTypes) {
		return ErrMime
	}
	probeMetadata := map[string]any{"mimetype": contentType}
	if size >= 0 {
		probeMetadata["contentLength"] = size
	}
	metadataRaw, err := json.Marshal(probeMetadata)
	if err != nil {
		return err
	}
	userRaw, err := json.Marshal(userMetadata)
	if err != nil {
		return err
	}
	ownerUUID := nullableOwnerUUID(owner)
	err = s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var execErr error
		if upsert {
			_, execErr = tx.Exec(ctx, `
				insert into storage.objects(bucket_id,name,metadata,user_metadata,version,owner,owner_id)
				values($1,$2,$3,$4,$5,$6,$7)
				on conflict(bucket_id,name) do update set
				  metadata=excluded.metadata,user_metadata=excluded.user_metadata,
				  version=excluded.version,updated_at=now(),owner=excluded.owner,owner_id=excluded.owner_id`,
				bucket, name, metadataRaw, userRaw, uuid.NewString(), ownerUUID, owner)
		} else {
			_, execErr = tx.Exec(ctx, `
				insert into storage.objects(bucket_id,name,metadata,user_metadata,version,owner,owner_id)
				values($1,$2,$3,$4,$5,$6,$7)`, bucket, name, metadataRaw, userRaw, uuid.NewString(), ownerUUID, owner)
		}
		if execErr != nil {
			return execErr
		}
		return errPermissionProbeRollback
	})
	if errors.Is(err, errPermissionProbeRollback) {
		return nil
	}
	return normalizeError(err)
}

func nullableOwnerUUID(owner string) any {
	id, err := uuid.Parse(owner)
	if err != nil {
		return nil
	}
	return id
}

// GetObjectRange returns an inclusive byte range without reading the skipped
// prefix through the API process. rangeSize is the returned body length and
// totalSize is the complete object size.
func (s *Service) GetObjectRange(ctx context.Context, claims auth.Claims, bucket, name string, allowPublic bool, start, end int64) (object Object, body io.ReadCloser, rangeSize, totalSize int64, contentType string, err error) {
	if start < 0 || end < start {
		return Object{}, nil, 0, 0, "", fmt.Errorf("invalid object range")
	}
	object, err = s.authorizeObjectRead(ctx, claims, bucket, name, allowPublic)
	if err != nil {
		return Object{}, nil, 0, 0, "", err
	}
	store, ok := s.blobs.(blob.RangeStore)
	if !ok {
		return Object{}, nil, 0, 0, "", fmt.Errorf("blob backend does not support ranged reads")
	}
	body, info, err := store.GetRange(ctx, s.Key(bucket, name, object.Version), start, end)
	if err != nil {
		return Object{}, nil, 0, 0, "", fmt.Errorf("read object range: %w", err)
	}
	if end >= info.Size {
		_ = body.Close()
		return Object{}, nil, 0, info.Size, "", fmt.Errorf("invalid object range")
	}
	return object, body, end - start + 1, info.Size, info.ContentType, nil
}

func (s *Service) DeleteObject(ctx context.Context, claims auth.Claims, bucket, name string) error {
	return s.deleteObject(ctx, claims, bucket, name, nil)
}

// DeleteObjectVersion deletes only when versionID is the current row version.
// Storage's current versioning migration is a dark schema (one live row per
// bucket/name), but the REST API still uses versionId as an optimistic pin so
// a stale client cannot delete an object that was overwritten in the meantime.
func (s *Service) DeleteObjectVersion(ctx context.Context, claims auth.Claims, bucket, name, versionID string) error {
	return s.deleteObject(ctx, claims, bucket, name, &versionID)
}

func (s *Service) deleteObject(ctx context.Context, claims auth.Claims, bucket, name string, versionID *string) error {
	if err := ValidateObjectName(name); err != nil {
		return err
	}
	var versionValue pgtype.Text
	version := ""
	queued := false
	deleteQueued := false
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		if err := lockObjectTx(ctx, tx, bucket, name); err != nil {
			return err
		}
		// Exercise the real caller-scoped DELETE policy, but keep the row until
		// pg-boss can be written by the connection owner in this same transaction.
		// The advisory lock serializes every compliant Go/native object writer.
		if _, err := tx.Exec(ctx, `savepoint storage_delete_permission_probe`); err != nil {
			return err
		}
		permissionDelete := "delete from storage.objects where bucket_id=$1 and name=$2 returning version"
		permissionArgs := []any{bucket, name}
		if versionID != nil {
			permissionDelete = "delete from storage.objects where bucket_id=$1 and name=$2 and version=$3 returning version"
			permissionArgs = append(permissionArgs, *versionID)
		}
		if err := tx.QueryRow(ctx, permissionDelete, permissionArgs...).Scan(&versionValue); err != nil {
			return err
		}
		if versionValue.Valid {
			version = versionValue.String
		}
		if _, err := tx.Exec(ctx, `rollback to savepoint storage_delete_permission_probe`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `release savepoint storage_delete_permission_probe`); err != nil {
			return err
		}
		if err := resetRoleForInternalWork(ctx, tx); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `
			delete from storage.objects
			where bucket_id=$1 and name=$2 and version is not distinct from $3
			returning version`, bucket, name, versionValue).Scan(&versionValue); err != nil {
			return err
		}
		if version != "" {
			var deleteErr error
			deleteQueued, deleteErr = s.enqueueObjectDeleteTx(ctx, tx, ObjectDeleteEvent{BucketID: bucket, Name: name, Version: version})
			if deleteErr != nil {
				return deleteErr
			}
		}
		var queueErr error
		queued, queueErr = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{Type: "ObjectRemoved:Delete", BucketID: bucket, Name: name, Version: version})
		return queueErr
	})
	if err != nil {
		return normalizeError(err)
	}
	if version != "" && !deleteQueued {
		var queueErr error
		deleteQueued, queueErr = s.enqueueObjectDelete(ctx, ObjectDeleteEvent{BucketID: bucket, Name: name, Version: version})
		if queueErr != nil {
			return fmt.Errorf("object metadata was deleted but blob cleanup enqueue failed: %w", queueErr)
		}
	}
	if !deleteQueued {
		// Without a worker, delete only after PostgreSQL has committed. A lost
		// COMMIT acknowledgement can now leave an orphaned blob (recoverable by
		// the scanner), never live metadata pointing at bytes already removed.
		if err := s.blobs.Delete(ctx, s.Key(bucket, name, version)); err != nil {
			return err
		}
		if version != "" {
			if err := s.blobs.Delete(ctx, s.Key(bucket, name, version)+".info"); err != nil {
				return err
			}
		}
	}
	if !queued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: "ObjectRemoved:Delete", BucketID: bucket, Name: name, Version: version}); queueErr != nil {
			return fmt.Errorf("object was deleted but lifecycle enqueue failed: %w", queueErr)
		}
	}
	return nil
}

// CopyObject deliberately goes through the same read/upload paths as REST and
// TUS. It preserves the logical metadata contract while allocating a fresh
// physical version for the destination.
func (s *Service) CopyObject(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string, copyMetadata, upsert bool, metadata map[string]string) (Object, error) {
	return s.copyObjectWithConditions(ctx, claims, sourceBucket, sourceName, destinationBucket, destinationName, copyMetadata, upsert, metadata, nil, CopyConditions{}, "standard")
}

func (s *Service) CopyObjectWithUserMetadata(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string, copyMetadata, upsert bool, metadata map[string]string, replacementUserMetadata map[string]any) (Object, error) {
	return s.copyObjectWithConditions(ctx, claims, sourceBucket, sourceName, destinationBucket, destinationName, copyMetadata, upsert, metadata, replacementUserMetadata, CopyConditions{}, "standard")
}

func (s *Service) CopyObjectWithConditions(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string, copyMetadata, upsert bool, metadata map[string]string, replacementUserMetadata map[string]any, conditions CopyConditions) (Object, error) {
	return s.copyObjectWithConditions(ctx, claims, sourceBucket, sourceName, destinationBucket, destinationName, copyMetadata, upsert, metadata, replacementUserMetadata, conditions, "standard")
}

// CopyObjectWithConditionsAndUploadType is used by the S3 protocol so its
// lifecycle payload retains the native uploadType while sharing REST copy
// authorization and consistency semantics.
func (s *Service) CopyObjectWithConditionsAndUploadType(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string, copyMetadata, upsert bool, metadata map[string]string, replacementUserMetadata map[string]any, conditions CopyConditions, uploadType string) (Object, error) {
	return s.copyObjectWithConditions(ctx, claims, sourceBucket, sourceName, destinationBucket, destinationName, copyMetadata, upsert, metadata, replacementUserMetadata, conditions, uploadType)
}

func (s *Service) copyObjectWithConditions(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string, copyMetadata, upsert bool, metadata map[string]string, replacementUserMetadata map[string]any, conditions CopyConditions, uploadType string) (Object, error) {
	if destinationBucket == "" {
		destinationBucket = sourceBucket
	}
	source, body, size, contentType, err := s.GetObject(ctx, claims, sourceBucket, sourceName, false)
	if err != nil {
		return Object{}, err
	}
	defer body.Close()
	if !copyConditionsMatch(source, conditions) {
		return Object{}, ErrPreconditionFailed
	}
	cacheControl, _ := source.Metadata["cacheControl"].(string)
	if !copyMetadata {
		cacheControl = ""
		contentType = "application/octet-stream"
	}
	if value, ok := metadata["cacheControl"]; ok {
		cacheControl = value
	}
	if value, ok := metadata["mimetype"]; ok {
		contentType = value
	}
	userMetadata := replacementUserMetadata
	if copyMetadata {
		userMetadata = source.UserMetadata
	}
	if uploadType == "" {
		uploadType = "standard"
	}
	extraMetadata := map[string]any{}
	if copyMetadata {
		if xRobotsTag, ok := source.Metadata["xRobotsTag"].(string); ok && xRobotsTag != "" {
			extraMetadata["xRobotsTag"] = xRobotsTag
		}
	}
	return s.uploadWithVersion(ctx, claims, destinationBucket, destinationName, body, size, contentType, cacheControl, upsert, userMetadata, extraMetadata, "", uploadType, true, "ObjectCreated:Copy")
}

func copyConditionsMatch(source Object, conditions CopyConditions) bool {
	etag := source.Version
	if value, ok := source.Metadata["eTag"].(string); ok && value != "" {
		etag = strings.Trim(value, "\"")
	}
	matchTag := func(header string) bool {
		for _, candidate := range strings.Split(header, ",") {
			candidate = strings.TrimSpace(candidate)
			if candidate == "*" || strings.Trim(candidate, "\"") == etag {
				return true
			}
		}
		return false
	}
	if conditions.IfMatch != "" {
		if !matchTag(conditions.IfMatch) {
			return false
		}
		// S3 explicitly gives a true If-Match precedence over a false
		// If-Unmodified-Since when both copy-source conditions are present.
		conditions.IfUnmodifiedSince = nil
	}
	if conditions.IfNoneMatch != "" && matchTag(conditions.IfNoneMatch) {
		return false
	}
	modified := source.UpdatedAt.UTC().Truncate(time.Second)
	if conditions.IfModifiedSince != nil && !modified.After(conditions.IfModifiedSince.UTC().Truncate(time.Second)) {
		return false
	}
	if conditions.IfUnmodifiedSince != nil && modified.After(conditions.IfUnmodifiedSince.UTC().Truncate(time.Second)) {
		return false
	}
	return true
}

func (s *Service) MoveObject(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName string) (Object, error) {
	if destinationBucket == "" {
		destinationBucket = sourceBucket
	}
	if err := ValidateObjectName(sourceName); err != nil {
		return Object{}, err
	}
	if err := ValidateObjectName(destinationName); err != nil {
		return Object{}, err
	}

	newVersion := uuid.NewString()
	if err := s.checkMovePermission(ctx, claims, sourceBucket, sourceName, destinationBucket, destinationName, newVersion); err != nil {
		return Object{}, err
	}

	source, found, err := s.findObjectSuper(ctx, sourceBucket, sourceName)
	if err != nil {
		return Object{}, err
	}
	if !found {
		return Object{}, ErrNotFound
	}
	if sourceBucket == destinationBucket && sourceName == destinationName {
		return source, nil
	}

	metadata, err := s.copyMoveCandidate(ctx, source, sourceBucket, sourceName, destinationBucket, destinationName, newVersion)
	if err != nil {
		s.cleanupMoveCandidate(ctx, destinationBucket, destinationName, newVersion)
		return Object{}, err
	}

	var object Object
	var lockedSource Object
	deleteQueued := false
	removedQueued := false
	createdQueued := false
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := lockObjectPairTx(ctx, tx, sourceBucket, sourceName, destinationBucket, destinationName); err != nil {
			return err
		}
		if err := scanObject(tx.QueryRow(ctx, `
			select id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at
			from storage.objects where bucket_id=$1 and name=$2 for update`, sourceBucket, sourceName), &lockedSource); err != nil {
			return err
		}
		if lockedSource.ID != source.ID || lockedSource.Version != source.Version {
			return ErrPreconditionFailed
		}
		var destinationID string
		destinationErr := tx.QueryRow(ctx, `select id::text from storage.objects where bucket_id=$1 and name=$2 for update`, destinationBucket, destinationName).Scan(&destinationID)
		if destinationErr == nil {
			return ErrExists
		}
		if !errors.Is(destinationErr, pgx.ErrNoRows) {
			return destinationErr
		}

		metadataRaw, marshalErr := json.Marshal(metadata)
		if marshalErr != nil {
			return marshalErr
		}
		userMetadataRaw, marshalErr := json.Marshal(lockedSource.UserMetadata)
		if marshalErr != nil {
			return marshalErr
		}
		ownerUUID := nullableOwnerUUID(claims.Sub)
		if err := scanObject(tx.QueryRow(ctx, `
			update storage.objects set bucket_id=$2,name=$3,version=$4,metadata=$5,user_metadata=$6,
			  owner=$7,owner_id=$8,updated_at=now()
			where id=$1 and bucket_id=$9 and name=$10 and version is not distinct from $11
			returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at`,
			lockedSource.ID, destinationBucket, destinationName, newVersion, metadataRaw, userMetadataRaw,
			ownerUUID, claims.Sub, sourceBucket, sourceName, lockedSource.Version), &object); err != nil {
			return err
		}

		if lockedSource.Version != "" {
			deleteQueued, err = s.enqueueObjectDeleteTx(ctx, tx, ObjectDeleteEvent{
				BucketID: sourceBucket, Name: sourceName, Version: lockedSource.Version,
			})
			if err != nil {
				return err
			}
		}
		removedQueued, err = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{
			Type: "ObjectRemoved:Move", BucketID: sourceBucket, Name: sourceName,
			Version: lockedSource.Version, Metadata: lockedSource.Metadata,
		})
		if err != nil {
			return err
		}
		createdQueued, err = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{
			Type: "ObjectCreated:Move", BucketID: destinationBucket, Name: destinationName,
			Version: newVersion, Metadata: object.Metadata, UploadType: "standard",
			OldObject: &LifecycleObjectReference{BucketID: sourceBucket, Name: sourceName, Version: lockedSource.Version},
		})
		return err
	})
	if err != nil {
		// A lost COMMIT acknowledgement is successful only when the exact source
		// row and candidate version can be proven at the destination.
		committed, committedFound, lookupErr := s.findObjectSuper(ctx, destinationBucket, destinationName)
		if lookupErr == nil && committedFound && committed.ID == source.ID && committed.Version == newVersion {
			object = committed
		} else {
			if lookupErr == nil {
				s.cleanupMoveCandidate(ctx, destinationBucket, destinationName, newVersion)
			}
			return Object{}, normalizeError(err)
		}
	}

	if lockedSource.Version != "" && !deleteQueued {
		var queueErr error
		deleteQueued, queueErr = s.enqueueObjectDelete(ctx, ObjectDeleteEvent{BucketID: sourceBucket, Name: sourceName, Version: lockedSource.Version})
		if queueErr != nil {
			return Object{}, fmt.Errorf("object was moved but source cleanup enqueue failed: %w", queueErr)
		}
	}
	if !deleteQueued {
		_ = s.blobs.Delete(ctx, s.Key(sourceBucket, sourceName, lockedSource.Version))
	}
	if !removedQueued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: "ObjectRemoved:Move", BucketID: sourceBucket, Name: sourceName, Version: lockedSource.Version, Metadata: lockedSource.Metadata}); queueErr != nil {
			return Object{}, fmt.Errorf("object was moved but removal lifecycle enqueue failed: %w", queueErr)
		}
	}
	if !createdQueued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{
			Type: "ObjectCreated:Move", BucketID: destinationBucket, Name: destinationName,
			Version: newVersion, Metadata: object.Metadata, UploadType: "standard",
			OldObject: &LifecycleObjectReference{BucketID: sourceBucket, Name: sourceName, Version: lockedSource.Version},
		}); queueErr != nil {
			return Object{}, fmt.Errorf("object was moved but creation lifecycle enqueue failed: %w", queueErr)
		}
	}
	return object, nil
}

func (s *Service) checkMovePermission(ctx context.Context, claims auth.Claims, sourceBucket, sourceName, destinationBucket, destinationName, newVersion string) error {
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		var sourceID string
		if err := tx.QueryRow(ctx, `select id::text from storage.objects where bucket_id=$1 and name=$2`, sourceBucket, sourceName).Scan(&sourceID); err != nil {
			return err
		}
		ownerUUID := nullableOwnerUUID(claims.Sub)
		command, err := tx.Exec(ctx, `
			update storage.objects set bucket_id=$2,name=$3,version=$4,owner=$5,owner_id=$6
			where id=$1 and bucket_id=$7 and name=$8`,
			sourceID, destinationBucket, destinationName, newVersion, ownerUUID, claims.Sub, sourceBucket, sourceName)
		if err != nil {
			return err
		}
		if command.RowsAffected() != 1 {
			return ErrNotFound
		}
		return errPermissionProbeRollback
	})
	if errors.Is(err, errPermissionProbeRollback) {
		return nil
	}
	return normalizeError(err)
}

func lockObjectPairTx(ctx context.Context, tx pgx.Tx, sourceBucket, sourceName, destinationBucket, destinationName string) error {
	objects := [][2]string{{sourceBucket, sourceName}, {destinationBucket, destinationName}}
	sort.Slice(objects, func(i, j int) bool {
		return objects[i][0]+"\x00"+objects[i][1] < objects[j][0]+"\x00"+objects[j][1]
	})
	for i, object := range objects {
		if i > 0 && object == objects[i-1] {
			continue
		}
		if err := lockObjectTx(ctx, tx, object[0], object[1]); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) copyMoveCandidate(ctx context.Context, source Object, sourceBucket, sourceName, destinationBucket, destinationName, newVersion string) (map[string]any, error) {
	sourceKey := s.Key(sourceBucket, sourceName, source.Version)
	destinationKey := s.Key(destinationBucket, destinationName, newVersion)
	body, info, err := s.blobs.Get(ctx, sourceKey)
	if err != nil {
		return nil, fmt.Errorf("read move source data: %w", err)
	}
	contentType := info.ContentType
	if contentType == "" {
		contentType, _ = source.Metadata["mimetype"].(string)
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	var etag string
	if copier, ok := s.blobs.(blob.CopyStore); ok {
		if closeErr := body.Close(); closeErr != nil {
			return nil, fmt.Errorf("close move source data: %w", closeErr)
		}
		result, copyErr := copier.Copy(ctx, sourceKey, destinationKey)
		if copyErr != nil {
			return nil, fmt.Errorf("copy move destination data: %w", copyErr)
		}
		etag = result.ETag
	} else {
		defer body.Close()
		etag, err = s.blobs.Put(ctx, destinationKey, body, info.Size, contentType, map[string]string{"version": newVersion})
	}
	if err != nil {
		return nil, fmt.Errorf("write move destination data: %w", err)
	}
	if etag == "" {
		etag = info.ETag
	}
	metadata := make(map[string]any, len(source.Metadata)+3)
	for key, value := range source.Metadata {
		metadata[key] = value
	}
	for key, value := range uploadedObjectMetadata(info.Size, contentType, metadataStringValue(metadata, "cacheControl"), etag) {
		metadata[key] = value
	}
	return metadata, nil
}

func uploadedObjectMetadata(size int64, contentType, cacheControl, etag string) map[string]any {
	lastModified := time.Now().UTC().Truncate(time.Millisecond)
	return map[string]any{
		"size": size, "mimetype": contentType, "cacheControl": cacheControl,
		"eTag": quoteObjectETag(etag), "lastModified": lastModified.Format(time.RFC3339Nano),
		"contentLength": size, "httpStatusCode": 200,
	}
}

func quoteObjectETag(etag string) string {
	etag = strings.TrimSpace(strings.Trim(etag, `"`))
	if etag == "" {
		return ""
	}
	return `"` + etag + `"`
}

func metadataStringValue(metadata map[string]any, key string) string {
	value, _ := metadata[key].(string)
	return value
}

func (s *Service) cleanupMoveCandidate(ctx context.Context, bucket, name, version string) {
	queued := false
	if s.events != nil {
		queueErr := s.db.Super(ctx, func(tx pgx.Tx) error {
			var err error
			queued, err = s.enqueueObjectDeleteTx(ctx, tx, ObjectDeleteEvent{BucketID: bucket, Name: name, Version: version})
			return err
		})
		if queueErr != nil {
			queued = false
		}
	}
	if !queued {
		_ = s.blobs.Delete(ctx, s.Key(bucket, name, version))
	}
}

func (s *Service) SetUserMetadata(ctx context.Context, claims auth.Claims, bucket, name string, values map[string]string) error {
	converted := make(map[string]any, len(values))
	for key, value := range values {
		converted[key] = value
	}
	return s.SetObjectUserMetadata(ctx, claims, bucket, name, converted)
}

func (s *Service) SetObjectUserMetadata(ctx context.Context, claims auth.Claims, bucket, name string, values map[string]any) error {
	raw, err := json.Marshal(values)
	if err != nil {
		return err
	}
	return s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		command, err := tx.Exec(ctx, "update storage.objects set user_metadata=$3::jsonb, updated_at=now() where bucket_id=$1 and name=$2", bucket, name, raw)
		if err != nil {
			return err
		}
		if command.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	})
}

type rowScanner interface{ Scan(...any) error }

func scanBucket(row rowScanner, bucket *Bucket) error {
	return normalizeError(row.Scan(&bucket.ID, &bucket.Name, &bucket.Owner, &bucket.Public, &bucket.CreatedAt, &bucket.UpdatedAt, &bucket.FileSizeLimit, &bucket.AllowedMimeTypes, &bucket.Type))
}
func scanObject(row rowScanner, object *Object) error {
	return scanObjectFields(row, object, nil)
}

func scanObjectWithPrevious(row rowScanner, object *Object) (pgtype.Text, error) {
	var previous pgtype.Text
	if err := scanObjectFields(row, object, &previous); err != nil {
		return pgtype.Text{}, err
	}
	return previous, nil
}

func scanObjectFields(row rowScanner, object *Object, previous *pgtype.Text) error {
	var raw, userRaw []byte
	var version pgtype.Text
	var createdAt, updatedAt pgtype.Timestamptz
	destinations := []any{&object.ID, &object.BucketID, &object.Name, &raw, &userRaw, &version, &createdAt, &updatedAt}
	if previous != nil {
		destinations = append(destinations, previous)
	}
	if err := row.Scan(destinations...); err != nil {
		return normalizeError(err)
	}
	if version.Valid {
		object.Version = version.String
	}
	if createdAt.Valid {
		object.CreatedAt = createdAt.Time
	}
	if updatedAt.Valid {
		object.UpdatedAt = updatedAt.Time
	}
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &object.Metadata); err != nil {
			return err
		}
	}
	if object.Metadata == nil {
		object.Metadata = map[string]any{}
	}
	if len(userRaw) > 0 && string(userRaw) != "null" {
		if err := json.Unmarshal(userRaw, &object.UserMetadata); err != nil {
			return err
		}
	}
	if object.UserMetadata == nil {
		object.UserMetadata = map[string]any{}
	}
	return nil
}
func normalizeError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return ErrExists
	}
	if message, ok := AccessDenied(err); ok {
		return &AccessDeniedError{Message: message}
	}
	return err
}

// AccessDeniedError is PostgreSQL refusing a statement for lack of privilege (SQLSTATE 42501): a
// row-level security policy or a missing grant. Upstream Storage reports these as AccessDenied
// with a fixed message, never with the database's own text.
type AccessDeniedError struct{ Message string }

func (e *AccessDeniedError) Error() string { return e.Message }

// AccessDenied reports whether err is such a privilege failure, wrapped or not, and the message
// to show for it.
func AccessDenied(err error) (string, bool) {
	var denied *AccessDeniedError
	if errors.As(err, &denied) {
		return denied.Message, true
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		return "", false
	}
	if strings.Contains(pgErr.Message, "row-level security") {
		return "new row violates row-level security policy", true
	}
	return pgErr.Message, true
}

func escapeLike(input string) string {
	return strings.NewReplacer("\\", "\\\\", "%", "\\%", "_", "\\_").Replace(input)
}

// ValidateObjectName keeps logical object keys inside the tenant/bucket
// namespace when a filesystem backend maps slash-delimited keys to paths.
// Dot segments are never needed for an object identity and would otherwise be
// normalized by filepath.Clean into a sibling tenant.
func ValidateObjectName(name string) error {
	if name == "" || strings.HasPrefix(name, "/") || strings.Contains(name, "//") || strings.ContainsRune(name, '\x00') {
		return fmt.Errorf("invalid object name")
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "." || segment == ".." || strings.ContainsRune(segment, '\\') {
			return fmt.Errorf("invalid object name")
		}
	}
	return nil
}
