package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/blob"
)

var (
	ErrBackendUnsupported      = errors.New("operation is not supported by the configured storage backend")
	ErrInvalidIcebergS3Request = errors.New("invalid Iceberg S3 request")
	ErrInvalidIcebergS3Range   = errors.New("invalid Iceberg S3 copy source range")
	ErrInvalidPartOrder        = errors.New("multipart parts must be in ascending part-number order")
	ErrInvalidPart             = errors.New("multipart part is missing or its ETag does not match")
)

type IcebergS3Object struct {
	ETag         string
	Size         int64
	ContentType  string
	CacheControl string
	LastModified time.Time
	Metadata     map[string]string
}

type IcebergS3Part struct {
	Number       int
	ETag         string
	Size         int64
	LastModified time.Time
}

type IcebergS3PartList struct {
	Parts                []IcebergS3Part
	PartNumberMarker     int
	NextPartNumberMarker int
	MaxParts             int
	IsTruncated          bool
}

type IcebergS3CompletePart struct {
	Number int
	ETag   string
}

type IcebergS3CopyOptions struct {
	ReplaceMetadata bool
	ContentType     string
	CacheControl    string
	Metadata        map[string]string
	ReplaceTags     bool
	Tags            map[string]string
	Conditions      CopyConditions
}

func (s *Service) icebergBucketStore() (blob.BucketStore, error) {
	store, ok := s.blobs.(blob.BucketStore)
	if !ok {
		return nil, ErrBackendUnsupported
	}
	return store, nil
}

// icebergS3SizeLimitReader keeps trusted physical-bucket writes under the
// tenant ceiling even when a caller cannot provide a content length. The
// backend sees ErrSize before it can commit an over-limit stream.
type icebergS3SizeLimitReader struct {
	reader    io.Reader
	remaining int64
}

func (r *icebergS3SizeLimitReader) Read(buffer []byte) (int, error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	if r.remaining > 0 {
		if int64(len(buffer)) > r.remaining {
			buffer = buffer[:r.remaining]
		}
		n, err := r.reader.Read(buffer)
		r.remaining -= int64(n)
		return n, err
	}

	// Probe one byte after the limit. Returning ErrSize without forwarding the
	// byte prevents a provider client from treating an oversized stream as a
	// successful object truncated at the limit.
	var probe [1]byte
	n, err := r.reader.Read(probe[:])
	if n > 0 {
		return 0, ErrSize
	}
	return 0, err
}

func (s *Service) enforceIcebergS3ObjectLimit(body io.Reader, size int64) (io.Reader, error) {
	if s.tenantFileSizeLimit == nil {
		return body, nil
	}
	limit := *s.tenantFileSizeLimit
	if size >= 0 && size > limit {
		return nil, ErrSize
	}
	if limit < 0 {
		return nil, ErrSize
	}
	return &icebergS3SizeLimitReader{reader: body, remaining: limit}, nil
}

func (s *Service) checkIcebergS3ObjectSize(size int64) error {
	if s.tenantFileSizeLimit != nil && (size < 0 || size > *s.tenantFileSizeLimit) {
		return ErrSize
	}
	return nil
}

// PutIcebergS3Object writes directly to an authorized physical bucket. It
// deliberately bypasses storage.objects, tenant key prefixes and lifecycle
// events; authorization of physicalBucket belongs to iceberg.ResolveS3Bucket.
func (s *Service) PutIcebergS3Object(ctx context.Context, physicalBucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata map[string]string) (IcebergS3Object, error) {
	return s.putIcebergS3Object(ctx, physicalBucket, key, body, size, contentType, cacheControl, metadata, nil, false)
}

func (s *Service) PutIcebergS3ObjectWithTags(ctx context.Context, physicalBucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata, objectTags map[string]string) (IcebergS3Object, error) {
	return s.putIcebergS3Object(ctx, physicalBucket, key, body, size, contentType, cacheControl, metadata, objectTags, true)
}

func (s *Service) putIcebergS3Object(ctx context.Context, physicalBucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata, objectTags map[string]string, tagged bool) (IcebergS3Object, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3Object{}, err
	}
	body, err := enforceEmptyFolderBody(key, body, size)
	if err != nil {
		return IcebergS3Object{}, err
	}
	body, err = s.enforceIcebergS3ObjectLimit(body, size)
	if err != nil {
		return IcebergS3Object{}, err
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return IcebergS3Object{}, err
	}
	if contentType == "" {
		contentType = mime.TypeByExtension(path.Ext(key))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	var result minio.UploadInfo
	if tagged {
		taggedStore, ok := s.blobs.(blob.BucketTaggedPutStore)
		if !ok {
			return IcebergS3Object{}, ErrBackendUnsupported
		}
		result, err = taggedStore.PutObjectWithTags(ctx, physicalBucket, key, body, size, contentType, cacheControl, metadata, objectTags)
	} else {
		result, err = store.PutObject(ctx, physicalBucket, key, body, size, contentType, cacheControl, metadata)
	}
	if err != nil {
		return IcebergS3Object{}, err
	}
	return IcebergS3Object{
		ETag:         trimS3ETag(result.ETag),
		Size:         result.Size,
		ContentType:  contentType,
		CacheControl: cacheControl,
		LastModified: result.LastModified,
		Metadata:     cloneStringMap(metadata),
	}, nil
}

func (s *Service) GetIcebergS3Object(ctx context.Context, physicalBucket, key string) (IcebergS3Object, io.ReadCloser, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3Object{}, nil, err
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return IcebergS3Object{}, nil, err
	}
	body, info, err := store.GetObject(ctx, physicalBucket, key)
	if err != nil {
		return IcebergS3Object{}, nil, err
	}
	return IcebergS3Object{
		ETag:         trimS3ETag(info.ETag),
		Size:         info.Size,
		ContentType:  info.ContentType,
		CacheControl: info.Metadata.Get("Cache-Control"),
		LastModified: info.LastModified,
		Metadata:     cloneStringMap(info.UserMetadata),
	}, body, nil
}

// GetIcebergS3ObjectRange opens an inclusive range directly at the physical
// backend. Callers should first obtain the object's size/metadata with
// GetIcebergS3Object so invalid HTTP ranges can be reported as S3 416s.
func (s *Service) GetIcebergS3ObjectRange(ctx context.Context, physicalBucket, key string, start, end int64) (IcebergS3Object, io.ReadCloser, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3Object{}, nil, err
	}
	store, ok := s.blobs.(blob.BucketRangeStore)
	if !ok {
		return IcebergS3Object{}, nil, ErrBackendUnsupported
	}
	body, info, err := store.GetObjectRange(ctx, physicalBucket, key, start, end)
	if err != nil {
		return IcebergS3Object{}, nil, err
	}
	return icebergS3ObjectFromInfo(info), body, nil
}

// CopyIcebergS3Object copies one already-authorized physical Iceberg object to
// another. The S3 backend uses a provider-side copy; the streaming fallback is
// retained for compatible test/custom backends. Because S3 CopyObject defaults
// to COPY for tags, a fallback backend must expose BucketTagStore; silently
// losing tags is never a valid fallback.
func (s *Service) CopyIcebergS3Object(ctx context.Context, sourceBucket, sourceKey, destinationBucket, destinationKey string, options IcebergS3CopyOptions) (IcebergS3Object, error) {
	if err := validateIcebergS3Target(sourceBucket, sourceKey); err != nil {
		return IcebergS3Object{}, err
	}
	if err := validateIcebergS3Target(destinationBucket, destinationKey); err != nil {
		return IcebergS3Object{}, err
	}
	source, body, err := s.GetIcebergS3Object(ctx, sourceBucket, sourceKey)
	if err != nil {
		return IcebergS3Object{}, err
	}
	if !icebergCopyConditionsMatch(source, options.Conditions) {
		_ = body.Close()
		return IcebergS3Object{}, ErrPreconditionFailed
	}
	if err := s.checkIcebergS3ObjectSize(source.Size); err != nil {
		_ = body.Close()
		return IcebergS3Object{}, err
	}

	contentType, cacheControl, metadata := source.ContentType, source.CacheControl, cloneStringMap(source.Metadata)
	if options.ReplaceMetadata {
		contentType = strings.TrimSpace(options.ContentType)
		if contentType == "" {
			contentType = "application/octet-stream"
		}
		cacheControl = options.CacheControl
		metadata = cloneStringMap(options.Metadata)
	}

	if copier, ok := s.blobs.(blob.BucketCopyStore); ok {
		_ = body.Close()
		if source.ETag == "" {
			return IcebergS3Object{}, fmt.Errorf("%w: copy source did not expose an ETag generation", ErrBackendUnsupported)
		}
		providerConditions := effectiveIcebergCopyConditions(options.Conditions)
		sourceOptions := minio.CopySrcOptions{
			Bucket: sourceBucket,
			Object: sourceKey,
			// Bind the provider operation to the exact generation whose size and
			// metadata were inspected above. Client preconditions were already
			// evaluated against that snapshot; If-None-Match and date conditions
			// remain additive provider guards.
			MatchETag:            `"` + source.ETag + `"`,
			NoMatchETag:          providerConditions.IfNoneMatch,
			MatchModifiedSince:   copyConditionTime(providerConditions.IfModifiedSince),
			MatchUnmodifiedSince: copyConditionTime(providerConditions.IfUnmodifiedSince),
		}
		destinationMetadata := cloneStringMap(metadata)
		if options.ReplaceMetadata {
			destinationMetadata["Content-Type"] = contentType
			if cacheControl != "" {
				destinationMetadata["Cache-Control"] = cacheControl
			}
		}
		result, err := copier.CopyObject(ctx, minio.CopyDestOptions{
			Bucket:          destinationBucket,
			Object:          destinationKey,
			UserMetadata:    destinationMetadata,
			ReplaceMetadata: options.ReplaceMetadata,
			UserTags:        cloneStringMap(options.Tags),
			ReplaceTags:     options.ReplaceTags,
		}, sourceOptions)
		if err != nil {
			return IcebergS3Object{}, err
		}
		return IcebergS3Object{
			ETag:         trimS3ETag(result.ETag),
			Size:         source.Size,
			ContentType:  contentType,
			CacheControl: cacheControl,
			LastModified: result.LastModified,
			Metadata:     metadata,
		}, nil
	}

	if sourceBucket == destinationBucket && sourceKey == destinationKey {
		_ = body.Close()
		return IcebergS3Object{}, fmt.Errorf("%w: copying an object onto itself requires a provider-side copy", ErrInvalidIcebergS3Request)
	}
	defer body.Close()

	tagStore, ok := s.blobs.(blob.BucketTagStore)
	if !ok {
		return IcebergS3Object{}, ErrBackendUnsupported
	}
	var copiedTags map[string]string
	if options.ReplaceTags {
		copiedTags = cloneStringMap(options.Tags)
	} else {
		copiedTags, err = tagStore.GetObjectTags(ctx, sourceBucket, sourceKey)
		if err != nil {
			return IcebergS3Object{}, err
		}
	}
	result, err := s.PutIcebergS3ObjectWithTags(ctx, destinationBucket, destinationKey, body, source.Size, contentType, cacheControl, metadata, copiedTags)
	if err != nil {
		return IcebergS3Object{}, err
	}
	return result, nil
}

func (s *Service) CopyIcebergS3MultipartPart(ctx context.Context, sourceBucket, sourceKey, destinationBucket, destinationKey, uploadID string, number int, start, end int64, ranged bool, conditions CopyConditions) (IcebergS3Part, error) {
	if err := validateIcebergS3Target(sourceBucket, sourceKey); err != nil {
		return IcebergS3Part{}, err
	}
	if err := validateIcebergS3Target(destinationBucket, destinationKey); err != nil {
		return IcebergS3Part{}, err
	}
	if uploadID == "" || number < 1 || number > 10000 {
		return IcebergS3Part{}, fmt.Errorf("%w: valid uploadId and partNumber are required", ErrInvalidIcebergS3Request)
	}
	source, body, err := s.GetIcebergS3Object(ctx, sourceBucket, sourceKey)
	if err != nil {
		return IcebergS3Part{}, err
	}
	if !icebergCopyConditionsMatch(source, conditions) {
		_ = body.Close()
		return IcebergS3Part{}, ErrPreconditionFailed
	}
	if ranged && (start < 0 || end < start || start >= source.Size || end >= source.Size) {
		_ = body.Close()
		return IcebergS3Part{}, ErrInvalidIcebergS3Range
	}
	copySize := source.Size
	if ranged {
		copySize = end - start + 1
	}
	if err := s.checkIcebergS3ObjectSize(copySize); err != nil {
		_ = body.Close()
		return IcebergS3Part{}, err
	}

	if copier, ok := s.blobs.(blob.BucketCopyStore); ok {
		_ = body.Close()
		if source.ETag == "" {
			return IcebergS3Part{}, fmt.Errorf("%w: copy source did not expose an ETag generation", ErrBackendUnsupported)
		}
		copyStart, copyLength := int64(0), int64(-1)
		if ranged {
			copyStart, copyLength = start, end-start+1
		}
		headers := icebergCopyConditionHeaders(effectiveIcebergCopyConditions(conditions))
		headers["x-amz-copy-source-if-match"] = `"` + source.ETag + `"`
		part, err := copier.CopyObjectPart(ctx, sourceBucket, sourceKey, destinationBucket, destinationKey, uploadID, number, copyStart, copyLength, headers)
		if err != nil {
			return IcebergS3Part{}, err
		}
		return IcebergS3Part{Number: number, ETag: trimS3ETag(part.ETag), Size: copySize, LastModified: time.Now().UTC()}, nil
	}

	if ranged {
		// Keep the same opened source generation whose size, ETag and
		// conditions were inspected above. Re-opening a range here can race an
		// overwrite and copy bytes from a different (possibly oversized)
		// generation.
		if _, err := io.CopyN(io.Discard, body, start); err != nil {
			_ = body.Close()
			return IcebergS3Part{}, err
		}
		body = struct {
			io.Reader
			io.Closer
		}{Reader: io.LimitReader(body, copySize), Closer: body}
	}
	defer body.Close()
	return s.putIcebergS3MultipartPart(ctx, destinationBucket, destinationKey, uploadID, number, body, copySize)
}

func (s *Service) GetIcebergS3ObjectTags(ctx context.Context, physicalBucket, key string) (map[string]string, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return nil, err
	}
	store, ok := s.blobs.(blob.BucketTagStore)
	if !ok {
		return nil, ErrBackendUnsupported
	}
	values, err := store.GetObjectTags(ctx, physicalBucket, key)
	if err != nil {
		return nil, err
	}
	return cloneStringMap(values), nil
}

func (s *Service) PutIcebergS3ObjectTags(ctx context.Context, physicalBucket, key string, values map[string]string) error {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return err
	}
	store, ok := s.blobs.(blob.BucketTagStore)
	if !ok {
		return ErrBackendUnsupported
	}
	return store.PutObjectTags(ctx, physicalBucket, key, cloneStringMap(values))
}

func (s *Service) DeleteIcebergS3ObjectTags(ctx context.Context, physicalBucket, key string) error {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return err
	}
	store, ok := s.blobs.(blob.BucketTagStore)
	if !ok {
		return ErrBackendUnsupported
	}
	return store.DeleteObjectTags(ctx, physicalBucket, key)
}

func icebergCopyConditionsMatch(source IcebergS3Object, conditions CopyConditions) bool {
	matchETag := func(header string) bool {
		for _, candidate := range strings.Split(header, ",") {
			candidate = strings.TrimSpace(candidate)
			if candidate == "*" || strings.Trim(candidate, "\"") == source.ETag {
				return true
			}
		}
		return false
	}
	if conditions.IfMatch != "" {
		if !matchETag(conditions.IfMatch) {
			return false
		}
		// S3 gives a true If-Match precedence over a false
		// If-Unmodified-Since when both are supplied.
		conditions.IfUnmodifiedSince = nil
	}
	if conditions.IfNoneMatch != "" && matchETag(conditions.IfNoneMatch) {
		return false
	}
	modified := source.LastModified.UTC().Truncate(time.Second)
	if conditions.IfModifiedSince != nil && !modified.After(conditions.IfModifiedSince.UTC().Truncate(time.Second)) {
		return false
	}
	if conditions.IfUnmodifiedSince != nil && modified.After(conditions.IfUnmodifiedSince.UTC().Truncate(time.Second)) {
		return false
	}
	return true
}

// effectiveIcebergCopyConditions returns the provider guards that remain
// after evaluating the request against the observed source snapshot. S3 gives
// a successful If-Match precedence over a failing If-Unmodified-Since; leaving
// the latter on the provider request would turn a locally successful condition
// into a spurious 412.
func effectiveIcebergCopyConditions(conditions CopyConditions) CopyConditions {
	if conditions.IfMatch != "" {
		conditions.IfUnmodifiedSince = nil
	}
	return conditions
}

func copyConditionTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return *value
}

func icebergCopyConditionHeaders(conditions CopyConditions) map[string]string {
	headers := make(map[string]string, 4)
	if conditions.IfMatch != "" {
		headers["x-amz-copy-source-if-match"] = conditions.IfMatch
	}
	if conditions.IfNoneMatch != "" {
		headers["x-amz-copy-source-if-none-match"] = conditions.IfNoneMatch
	}
	if conditions.IfModifiedSince != nil {
		headers["x-amz-copy-source-if-modified-since"] = conditions.IfModifiedSince.UTC().Format(http.TimeFormat)
	}
	if conditions.IfUnmodifiedSince != nil {
		headers["x-amz-copy-source-if-unmodified-since"] = conditions.IfUnmodifiedSince.UTC().Format(http.TimeFormat)
	}
	return headers
}

func icebergS3ObjectFromInfo(info minio.ObjectInfo) IcebergS3Object {
	return IcebergS3Object{
		ETag:         trimS3ETag(info.ETag),
		Size:         info.Size,
		ContentType:  info.ContentType,
		CacheControl: info.Metadata.Get("Cache-Control"),
		LastModified: info.LastModified,
		Metadata:     cloneStringMap(info.UserMetadata),
	}
}

func (s *Service) DeleteIcebergS3Object(ctx context.Context, physicalBucket, key string) error {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return err
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return err
	}
	return store.DeleteObject(ctx, physicalBucket, key)
}

func (s *Service) CreateIcebergS3Multipart(ctx context.Context, physicalBucket, key, contentType, cacheControl string, metadata map[string]string) (string, error) {
	return s.createIcebergS3Multipart(ctx, physicalBucket, key, contentType, cacheControl, metadata, nil, false)
}

func (s *Service) CreateIcebergS3MultipartWithTags(ctx context.Context, physicalBucket, key, contentType, cacheControl string, metadata, objectTags map[string]string) (string, error) {
	return s.createIcebergS3Multipart(ctx, physicalBucket, key, contentType, cacheControl, metadata, objectTags, true)
}

func (s *Service) createIcebergS3Multipart(ctx context.Context, physicalBucket, key, contentType, cacheControl string, metadata, objectTags map[string]string, tagged bool) (string, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return "", err
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return "", err
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if cacheControl == "" {
		cacheControl = "no-cache"
	}
	if tagged {
		taggedStore, ok := s.blobs.(blob.BucketTaggedMultipartStore)
		if !ok {
			return "", ErrBackendUnsupported
		}
		return taggedStore.CreateMultipartUploadWithTags(ctx, physicalBucket, key, contentType, cacheControl, cloneStringMap(metadata), cloneStringMap(objectTags))
	}
	return store.CreateMultipartUpload(ctx, physicalBucket, key, contentType, cacheControl, metadata)
}

func (s *Service) PutIcebergS3MultipartPart(ctx context.Context, physicalBucket, key, uploadID string, number int, body io.Reader, size int64) (IcebergS3Part, error) {
	return s.putIcebergS3MultipartPart(ctx, physicalBucket, key, uploadID, number, body, size)
}

func (s *Service) putIcebergS3MultipartPart(ctx context.Context, physicalBucket, key, uploadID string, number int, body io.Reader, size int64) (IcebergS3Part, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3Part{}, err
	}
	if uploadID == "" {
		return IcebergS3Part{}, fmt.Errorf("%w: uploadId is required", ErrInvalidIcebergS3Request)
	}
	if number < 1 || number > 10000 {
		return IcebergS3Part{}, fmt.Errorf("%w: partNumber must be between 1 and 10000", ErrInvalidIcebergS3Request)
	}
	if size < 0 {
		return IcebergS3Part{}, fmt.Errorf("%w: content length is required for multipart upload parts", ErrInvalidIcebergS3Request)
	}
	// Reject a part that can never fit, but do not hold a metadata transaction
	// while streaming a potentially slow client body. The exact aggregate is
	// enforced from provider part snapshots during CompleteMultipartUpload.
	if err := s.checkIcebergS3ObjectSize(size); err != nil {
		return IcebergS3Part{}, err
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return IcebergS3Part{}, err
	}
	part, err := store.PutMultipartPart(ctx, physicalBucket, key, uploadID, number, body, size)
	if err != nil {
		return IcebergS3Part{}, err
	}
	return icebergS3Part(part), nil
}

// icebergS3MultipartParts reads every provider page. Iceberg multipart state
// intentionally lives in the object provider, so quota checks must not assume
// the public ListParts page (at most 1000 entries) is the whole upload.
func (s *Service) icebergS3MultipartParts(ctx context.Context, physicalBucket, key, uploadID string) (map[int]IcebergS3Part, error) {
	store, err := s.icebergBucketStore()
	if err != nil {
		return nil, err
	}
	parts := make(map[int]IcebergS3Part)
	marker := 0
	for {
		result, err := store.ListMultipartParts(ctx, physicalBucket, key, uploadID, marker, 1000)
		if err != nil {
			return nil, err
		}
		for _, raw := range result.ObjectParts {
			if raw.PartNumber < 1 || raw.PartNumber > 10000 || raw.Size < 0 {
				return nil, fmt.Errorf("invalid multipart state returned by storage backend")
			}
			parts[raw.PartNumber] = icebergS3Part(raw)
		}
		if !result.IsTruncated {
			return parts, nil
		}
		next := result.NextPartNumberMarker
		if next <= marker || next > 10000 {
			return nil, fmt.Errorf("invalid multipart pagination returned by storage backend")
		}
		marker = next
	}
}

func (s *Service) ListIcebergS3MultipartParts(ctx context.Context, physicalBucket, key, uploadID string, marker, maxParts int) (IcebergS3PartList, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3PartList{}, err
	}
	if uploadID == "" {
		return IcebergS3PartList{}, fmt.Errorf("%w: uploadId is required", ErrInvalidIcebergS3Request)
	}
	if marker < 0 || marker > 10000 {
		return IcebergS3PartList{}, fmt.Errorf("%w: part-number-marker must be between 0 and 10000", ErrInvalidIcebergS3Request)
	}
	if maxParts < 1 || maxParts > 1000 {
		return IcebergS3PartList{}, fmt.Errorf("%w: max-parts must be between 1 and 1000", ErrInvalidIcebergS3Request)
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return IcebergS3PartList{}, err
	}
	result, err := store.ListMultipartParts(ctx, physicalBucket, key, uploadID, marker, maxParts)
	if err != nil {
		return IcebergS3PartList{}, err
	}
	parts := make([]IcebergS3Part, 0, len(result.ObjectParts))
	for _, part := range result.ObjectParts {
		parts = append(parts, icebergS3Part(part))
	}
	return IcebergS3PartList{
		Parts:                parts,
		PartNumberMarker:     result.PartNumberMarker,
		NextPartNumberMarker: result.NextPartNumberMarker,
		MaxParts:             result.MaxParts,
		IsTruncated:          result.IsTruncated,
	}, nil
}

func (s *Service) CompleteIcebergS3Multipart(ctx context.Context, physicalBucket, key, uploadID string, requested []IcebergS3CompletePart) (IcebergS3Object, error) {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return IcebergS3Object{}, err
	}
	if uploadID == "" {
		return IcebergS3Object{}, fmt.Errorf("%w: uploadId is required", ErrInvalidIcebergS3Request)
	}
	parts, err := validatedIcebergCompleteParts(requested)
	if err != nil {
		return IcebergS3Object{}, err
	}
	stored, err := s.icebergS3MultipartParts(ctx, physicalBucket, key, uploadID)
	if err != nil {
		return IcebergS3Object{}, err
	}
	total := int64(0)
	for _, requestedPart := range requested {
		storedPart, ok := stored[requestedPart.Number]
		if !ok {
			return IcebergS3Object{}, fmt.Errorf("%w: part %d was not found in the upload snapshot", ErrInvalidPart, requestedPart.Number)
		}
		if trimS3ETag(requestedPart.ETag) != storedPart.ETag {
			return IcebergS3Object{}, fmt.Errorf("%w: ETag for part %d does not match the upload snapshot", ErrInvalidPart, requestedPart.Number)
		}
		if s.tenantFileSizeLimit != nil {
			limit := *s.tenantFileSizeLimit
			if limit < 0 || storedPart.Size > limit-total {
				return IcebergS3Object{}, ErrSize
			}
		}
		total += storedPart.Size
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return IcebergS3Object{}, err
	}
	// The provider atomically validates the requested ETags while completing.
	// If a concurrent UploadPart replaced a selected part after our snapshot,
	// S3 rejects this call with InvalidPart instead of exposing an object whose
	// bytes were not included in the quota calculation.
	result, err := store.CompleteMultipartUpload(ctx, physicalBucket, key, uploadID, parts)
	if err != nil {
		return IcebergS3Object{}, err
	}
	return IcebergS3Object{ETag: trimS3ETag(result.ETag), Size: result.Size, LastModified: result.LastModified}, nil
}

func (s *Service) AbortIcebergS3Multipart(ctx context.Context, physicalBucket, key, uploadID string) error {
	if err := validateIcebergS3Target(physicalBucket, key); err != nil {
		return err
	}
	if uploadID == "" {
		return fmt.Errorf("%w: uploadId is required", ErrInvalidIcebergS3Request)
	}
	store, err := s.icebergBucketStore()
	if err != nil {
		return err
	}
	return store.AbortMultipartUpload(ctx, physicalBucket, key, uploadID)
}

func validatedIcebergCompleteParts(requested []IcebergS3CompletePart) ([]minio.CompletePart, error) {
	if len(requested) == 0 {
		return nil, fmt.Errorf("%w: at least one completed part is required", ErrInvalidIcebergS3Request)
	}
	parts := make([]minio.CompletePart, 0, len(requested))
	lastPartNumber := 0
	for _, requestedPart := range requested {
		etag := trimS3ETag(requestedPart.ETag)
		if requestedPart.Number < 1 || requestedPart.Number > 10000 {
			return nil, fmt.Errorf("%w: partNumber %d must be between 1 and 10000", ErrInvalidIcebergS3Request, requestedPart.Number)
		}
		if etag == "" {
			return nil, fmt.Errorf("%w: ETag is required for part %d", ErrInvalidIcebergS3Request, requestedPart.Number)
		}
		if requestedPart.Number <= lastPartNumber {
			return nil, fmt.Errorf("%w: partNumber %d follows partNumber %d", ErrInvalidPartOrder, requestedPart.Number, lastPartNumber)
		}
		lastPartNumber = requestedPart.Number
		parts = append(parts, minio.CompletePart{PartNumber: requestedPart.Number, ETag: etag})
	}
	return parts, nil
}

func icebergS3Part(part minio.ObjectPart) IcebergS3Part {
	return IcebergS3Part{Number: part.PartNumber, ETag: trimS3ETag(part.ETag), Size: part.Size, LastModified: part.LastModified}
}

func validateIcebergS3Target(bucket, key string) error {
	if bucket == "" || strings.ContainsAny(bucket, "/\\\x00") {
		return fmt.Errorf("%w: invalid physical Iceberg bucket", ErrInvalidIcebergS3Request)
	}
	if key == "" || strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") || strings.ContainsRune(key, '\x00') {
		return fmt.Errorf("%w: invalid Iceberg object key", ErrInvalidIcebergS3Request)
	}
	for _, segment := range strings.Split(key, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.ContainsRune(segment, '\\') {
			return fmt.Errorf("%w: invalid Iceberg object key", ErrInvalidIcebergS3Request)
		}
	}
	return nil
}

func trimS3ETag(value string) string {
	return strings.Trim(strings.TrimSpace(value), `"`)
}

func cloneStringMap(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	result := make(map[string]string, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}
