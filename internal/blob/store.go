package blob

import (
	"context"
	"crypto/md5" // #nosec G501 -- S3-compatible ETags use MD5, not a security digest.
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/tags"

	"github.com/zhangjunzhao/go-storage/internal/config"
)

type Store interface {
	Put(context.Context, string, io.Reader, int64, string, map[string]string) (string, error)
	Get(context.Context, string) (io.ReadCloser, minio.ObjectInfo, error)
	Delete(context.Context, string) error
}

// CopyStore performs a provider-side copy inside the configured physical
// bucket. Storage uses it for moves so object bytes do not traverse the API
// process; simple backends may omit it and use the streaming fallback.
type CopyStore interface {
	Copy(context.Context, string, string) (minio.UploadInfo, error)
}

// ListedObject is the small, backend-neutral projection used by maintenance
// scanners. Key is always relative to the configured physical bucket/root.
type ListedObject struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// ListStore pages physical objects in bytewise key order. Cursor is the last
// key returned by the previous page and is deliberately opaque to callers.
// Implementations keep memory bounded even for very large buckets.
type ListStore interface {
	ListPage(context.Context, string, string, int) ([]ListedObject, string, error)
}

// RangeStore is implemented by backends that can fetch only the requested
// inclusive byte range. Keeping it optional preserves compatibility with
// small test adapters while production file and S3 stores both provide it.
type RangeStore interface {
	GetRange(context.Context, string, int64, int64) (io.ReadCloser, minio.ObjectInfo, error)
}

// MultipartStore exposes backend-native multipart staging for ordinary
// Storage objects. Multipart bytes never pass through PostgreSQL: S3 uses the
// provider multipart API and the file backend uses a shared staging directory.
type MultipartStore interface {
	BeginMultipart(context.Context, string, string, string, map[string]string) (string, error)
	WriteMultipartPart(context.Context, string, string, int, io.Reader, int64) (minio.ObjectPart, error)
	FinishMultipart(context.Context, string, string, []minio.CompletePart) (minio.UploadInfo, error)
	CancelMultipart(context.Context, string, string) error
}

// BucketStore is an optional capability for trusted pass-through operations
// where the physical bucket has already been authorized by the caller. It is
// intentionally separate from Store: ordinary Storage objects must continue
// to use the configured bucket and tenant/version-prefixed logical keys.
// Multipart methods are implemented only by the S3 backend.
type BucketStore interface {
	PutObject(context.Context, string, string, io.Reader, int64, string, string, map[string]string) (minio.UploadInfo, error)
	GetObject(context.Context, string, string) (io.ReadCloser, minio.ObjectInfo, error)
	DeleteObject(context.Context, string, string) error
	CreateMultipartUpload(context.Context, string, string, string, string, map[string]string) (string, error)
	PutMultipartPart(context.Context, string, string, string, int, io.Reader, int64) (minio.ObjectPart, error)
	ListMultipartParts(context.Context, string, string, string, int, int) (minio.ListObjectPartsResult, error)
	CompleteMultipartUpload(context.Context, string, string, string, []minio.CompletePart) (minio.UploadInfo, error)
	AbortMultipartUpload(context.Context, string, string, string) error
}

// BucketRangeStore is the ranged-read counterpart to BucketStore for trusted
// physical buckets (currently Iceberg table buckets). It avoids transferring
// the skipped prefix through the API process for large Parquet range reads.
type BucketRangeStore interface {
	GetObjectRange(context.Context, string, string, int64, int64) (io.ReadCloser, minio.ObjectInfo, error)
}

// BucketCopyStore exposes the two S3 server-side copy primitives used by the
// Iceberg data plane. Keeping this capability optional lets tests and custom
// backends use the streaming fallback while the production S3 backend avoids
// routing Parquet bytes through the API process.
type BucketCopyStore interface {
	CopyObject(context.Context, minio.CopyDestOptions, minio.CopySrcOptions) (minio.UploadInfo, error)
	CopyObjectPart(context.Context, string, string, string, string, string, int, int64, int64, map[string]string) (minio.CompletePart, error)
}

// BucketTagStore is the trusted-physical-bucket counterpart of the S3 object
// tagging API. Iceberg authorizes the physical bucket before these methods are
// called; ordinary Storage objects never use this interface directly.
type BucketTagStore interface {
	GetObjectTags(context.Context, string, string) (map[string]string, error)
	PutObjectTags(context.Context, string, string, map[string]string) error
	DeleteObjectTags(context.Context, string, string) error
}

// BucketTaggedPutStore lets the S3 backend attach x-amz-tagging atomically to
// a newly written object. A backend without this capability must reject a
// tagged PUT before writing bytes rather than leave a partially applied object.
type BucketTaggedPutStore interface {
	PutObjectWithTags(context.Context, string, string, io.Reader, int64, string, string, map[string]string, map[string]string) (minio.UploadInfo, error)
}

// BucketTaggedMultipartStore lets an S3-compatible backend bind object tags to
// a multipart upload at initiation time. Applying tags after completion is not
// equivalent: a crash can otherwise expose an untagged object, and providers
// use the initiation request as the source of the completed object's tags.
type BucketTaggedMultipartStore interface {
	CreateMultipartUploadWithTags(context.Context, string, string, string, string, map[string]string, map[string]string) (string, error)
}

type S3Store struct {
	client *minio.Client
	bucket string
}

// New selects the configured physical object backend. Both adapters preserve
// the same logical versioned key supplied by storage.Service.
func New(cfg config.Config) (Store, error) {
	if cfg.StorageBackend == "file" {
		return NewFile(cfg.StorageFileRoot)
	}
	return NewS3(cfg)
}

func NewS3(cfg config.Config) (*S3Store, error) {
	endpoint := strings.TrimSpace(cfg.StorageS3Endpoint)
	secure := true
	if parsed, err := url.Parse(endpoint); err == nil && parsed.Host != "" {
		endpoint = parsed.Host
		secure = parsed.Scheme == "https"
	}
	if endpoint == "" || cfg.StorageS3Bucket == "" {
		return nil, fmt.Errorf("STORAGE_S3_ENDPOINT and STORAGE_S3_BUCKET are required")
	}
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  s3CredentialProvider(cfg),
		Secure: secure,
		Region: cfg.StorageS3Region,
	})
	if err != nil {
		return nil, fmt.Errorf("create S3 client: %w", err)
	}
	return &S3Store{client: client, bucket: cfg.StorageS3Bucket}, nil
}

func s3CredentialProvider(cfg config.Config) *credentials.Credentials {
	if cfg.AWSAccessKeyID != "" || cfg.AWSSecretAccessKey != "" {
		return credentials.NewStaticV4(cfg.AWSAccessKeyID, cfg.AWSSecretAccessKey, cfg.AWSSessionToken)
	}
	// Match the AWS SDK default credential sources used by native Storage:
	// environment, shared config/credential file, then ECS/EC2/IRSA identity.
	return credentials.NewChainCredentials([]credentials.Provider{
		&credentials.EnvAWS{},
		&credentials.FileAWSCredentials{},
		&credentials.IAM{},
	})
}

// unknownLengthPartSize bounds the memory an upload of unknown length costs. Without it the
// client sizes its part buffer for a 5 TiB object (about 528 MiB) and allocates one per call.
// 16 MiB parts still allow objects of 160 GiB, far above any configured upload limit.
const unknownLengthPartSize = 16 << 20

func (s *S3Store) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string, metadata map[string]string) (string, error) {
	opts := minio.PutObjectOptions{ContentType: contentType, UserMetadata: metadata}
	if size < 0 {
		opts.PartSize = unknownLengthPartSize
	}
	result, err := s.client.PutObject(ctx, s.bucket, key, body, size, opts)
	if err != nil {
		return "", err
	}
	return result.ETag, nil
}

func (s *S3Store) Get(ctx context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	object, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	info, err := object.Stat()
	if err != nil {
		_ = object.Close()
		return nil, minio.ObjectInfo{}, err
	}
	return object, info, nil
}

func (s *S3Store) GetRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, minio.ObjectInfo, error) {
	if start < 0 || end < start {
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	opts := minio.GetObjectOptions{}
	if err := opts.SetRange(start, end); err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	info, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	if start >= info.Size || end >= info.Size {
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	object, err := s.client.GetObject(ctx, s.bucket, key, opts)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	return object, info, nil
}

func (s *S3Store) Delete(ctx context.Context, key string) error {
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{})
}

func (s *S3Store) Copy(ctx context.Context, sourceKey, destinationKey string) (minio.UploadInfo, error) {
	return s.client.CopyObject(ctx,
		minio.CopyDestOptions{Bucket: s.bucket, Object: destinationKey},
		minio.CopySrcOptions{Bucket: s.bucket, Object: sourceKey},
	)
}

func (s *S3Store) ListPage(ctx context.Context, prefix, cursor string, limit int) ([]ListedObject, string, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	// minio-go's high-level iterator follows continuation tokens internally.
	// A child cancellation bounds it to one scanner page; the channel is still
	// drained as required by minio-go so no listing goroutine is leaked.
	listCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	objects := make([]ListedObject, 0, limit)
	next := ""
	cancelledPage := false
	results := s.client.ListObjects(listCtx, s.bucket, minio.ListObjectsOptions{
		Prefix: prefix, Recursive: true, StartAfter: cursor, MaxKeys: limit,
	})
	for object := range results {
		if object.Err != nil {
			if cancelledPage && errors.Is(object.Err, context.Canceled) {
				continue
			}
			return nil, "", object.Err
		}
		if len(objects) >= limit {
			continue
		}
		objects = append(objects, ListedObject{Key: object.Key, Size: object.Size, LastModified: object.LastModified})
		if len(objects) == limit {
			next = object.Key
			cancelledPage = true
			cancel()
		}
	}
	if len(objects) < limit {
		next = ""
	}
	return objects, next, nil
}

func (s *S3Store) PutObject(ctx context.Context, bucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata map[string]string) (minio.UploadInfo, error) {
	return s.client.PutObject(ctx, bucket, key, body, size, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
	})
}

func (s *S3Store) PutObjectWithTags(ctx context.Context, bucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata, objectTags map[string]string) (minio.UploadInfo, error) {
	return s.client.PutObject(ctx, bucket, key, body, size, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
		UserTags:     objectTags,
	})
}

func (s *S3Store) GetObject(ctx context.Context, bucket, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	object, err := s.client.GetObject(ctx, bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	info, err := object.Stat()
	if err != nil {
		_ = object.Close()
		return nil, minio.ObjectInfo{}, err
	}
	return object, info, nil
}

func (s *S3Store) GetObjectRange(ctx context.Context, bucket, key string, start, end int64) (io.ReadCloser, minio.ObjectInfo, error) {
	if start < 0 || end < start {
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	info, err := s.client.StatObject(ctx, bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	if start >= info.Size || end >= info.Size {
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	opts := minio.GetObjectOptions{}
	if err := opts.SetRange(start, end); err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	object, err := s.client.GetObject(ctx, bucket, key, opts)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	return object, info, nil
}

func (s *S3Store) CopyObject(ctx context.Context, destination minio.CopyDestOptions, source minio.CopySrcOptions) (minio.UploadInfo, error) {
	return s.client.CopyObject(ctx, destination, source)
}

func (s *S3Store) CopyObjectPart(ctx context.Context, sourceBucket, sourceKey, destinationBucket, destinationKey, uploadID string, number int, start, length int64, headers map[string]string) (minio.CompletePart, error) {
	return (minio.Core{Client: s.client}).CopyObjectPart(ctx, sourceBucket, sourceKey, destinationBucket, destinationKey, uploadID, number, start, length, headers)
}

func (s *S3Store) GetObjectTags(ctx context.Context, bucket, key string) (map[string]string, error) {
	result, err := s.client.GetObjectTagging(ctx, bucket, key, minio.GetObjectTaggingOptions{})
	if err != nil {
		return nil, err
	}
	return result.ToMap(), nil
}

func (s *S3Store) PutObjectTags(ctx context.Context, bucket, key string, values map[string]string) error {
	objectTags, err := tags.NewTags(values, true)
	if err != nil {
		return err
	}
	return s.client.PutObjectTagging(ctx, bucket, key, objectTags, minio.PutObjectTaggingOptions{})
}

func (s *S3Store) DeleteObjectTags(ctx context.Context, bucket, key string) error {
	return s.client.RemoveObjectTagging(ctx, bucket, key, minio.RemoveObjectTaggingOptions{})
}

func (s *S3Store) DeleteObject(ctx context.Context, bucket, key string) error {
	return s.client.RemoveObject(ctx, bucket, key, minio.RemoveObjectOptions{})
}

func (s *S3Store) CreateMultipartUpload(ctx context.Context, bucket, key, contentType, cacheControl string, metadata map[string]string) (string, error) {
	return (minio.Core{Client: s.client}).NewMultipartUpload(ctx, bucket, key, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
	})
}

func (s *S3Store) CreateMultipartUploadWithTags(ctx context.Context, bucket, key, contentType, cacheControl string, metadata, objectTags map[string]string) (string, error) {
	return (minio.Core{Client: s.client}).NewMultipartUpload(ctx, bucket, key, minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
		UserTags:     objectTags,
	})
}

func (s *S3Store) PutMultipartPart(ctx context.Context, bucket, key, uploadID string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	return (minio.Core{Client: s.client}).PutObjectPart(ctx, bucket, key, uploadID, number, body, size, minio.PutObjectPartOptions{})
}

func (s *S3Store) ListMultipartParts(ctx context.Context, bucket, key, uploadID string, marker, maxParts int) (minio.ListObjectPartsResult, error) {
	return (minio.Core{Client: s.client}).ListObjectParts(ctx, bucket, key, uploadID, marker, maxParts)
}

func (s *S3Store) CompleteMultipartUpload(ctx context.Context, bucket, key, uploadID string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	return (minio.Core{Client: s.client}).CompleteMultipartUpload(ctx, bucket, key, uploadID, parts, minio.PutObjectOptions{})
}

func (s *S3Store) AbortMultipartUpload(ctx context.Context, bucket, key, uploadID string) error {
	return (minio.Core{Client: s.client}).AbortMultipartUpload(ctx, bucket, key, uploadID)
}

func (s *S3Store) BeginMultipart(ctx context.Context, key, contentType, cacheControl string, metadata map[string]string) (string, error) {
	return s.CreateMultipartUpload(ctx, s.bucket, key, contentType, cacheControl, metadata)
}

func (s *S3Store) WriteMultipartPart(ctx context.Context, key, uploadID string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	return s.PutMultipartPart(ctx, s.bucket, key, uploadID, number, body, size)
}

func (s *S3Store) FinishMultipart(ctx context.Context, key, uploadID string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	return s.CompleteMultipartUpload(ctx, s.bucket, key, uploadID, parts)
}

func (s *S3Store) CancelMultipart(ctx context.Context, key, uploadID string) error {
	err := s.AbortMultipartUpload(ctx, s.bucket, key, uploadID)
	if response := minio.ToErrorResponse(err); response.Code == "NoSuchUpload" || response.StatusCode == 404 {
		return nil
	}
	return err
}

type fileMetadata struct {
	ContentType string            `json:"contentType"`
	Metadata    map[string]string `json:"metadata"`
	ETag        string            `json:"etag"`
}

type FileStore struct{ root string }

func NewFile(root string) (*FileStore, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("STORAGE_FILE_ROOT is required for file backend")
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return nil, fmt.Errorf("create file storage root: %w", err)
	}
	return &FileStore{root: root}, nil
}

func (s *FileStore) path(key string) (string, error) {
	native := filepath.FromSlash(key)
	clean := filepath.Clean(native)
	if clean == "." || filepath.IsAbs(clean) || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("invalid object key")
	}
	if clean != native {
		return "", fmt.Errorf("object key contains non-canonical path segments")
	}
	return filepath.Join(s.root, clean), nil
}

func (s *FileStore) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string, metadata map[string]string) (string, error) {
	path, err := s.path(key)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return "", err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), ".upload-*")
	if err != nil {
		return "", err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	// The native file backend defaults STORAGE_FILE_ETAG_ALGORITHM to md5 and
	// S3-compatible clients expect the 32-hex content MD5 for a single-part
	// upload. This digest is an object identifier/checksum, not authentication.
	hash := md5.New() // #nosec G401 -- compatibility ETag, not a security digest.
	written, copyErr := io.Copy(io.MultiWriter(temp, hash), &contextReader{ctx: ctx, reader: body})
	if closeErr := temp.Close(); copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		return "", copyErr
	}
	if size >= 0 && written != size {
		return "", fmt.Errorf("content length does not match body")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := os.Rename(tempName, path); err != nil {
		return "", err
	}
	etag := hex.EncodeToString(hash.Sum(nil))
	raw, _ := json.Marshal(fileMetadata{ContentType: contentType, Metadata: metadata, ETag: etag})
	if err := os.WriteFile(path+".meta", raw, 0o640); err != nil {
		_ = os.Remove(path)
		return "", err
	}
	return etag, nil
}

func (s *FileStore) Get(ctx context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	path, err := s.path(key)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, minio.ObjectInfo{}, err
	}
	metadata := fileMetadata{}
	if raw, err := os.ReadFile(path + ".meta"); err == nil {
		_ = json.Unmarshal(raw, &metadata)
	}
	return file, minio.ObjectInfo{Size: info.Size(), ContentType: metadata.ContentType, ETag: metadata.ETag, LastModified: info.ModTime(), UserMetadata: metadata.Metadata}, nil
}

func (s *FileStore) GetRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, minio.ObjectInfo, error) {
	if start < 0 || end < start {
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	path, err := s.path(key)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, minio.ObjectInfo{}, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, minio.ObjectInfo{}, err
	}
	if start >= info.Size() || end >= info.Size() {
		_ = file.Close()
		return nil, minio.ObjectInfo{}, fmt.Errorf("invalid object range")
	}
	metadata := fileMetadata{}
	if raw, readErr := os.ReadFile(path + ".meta"); readErr == nil {
		_ = json.Unmarshal(raw, &metadata)
	}
	body := &sectionReadCloser{Reader: io.NewSectionReader(file, start, end-start+1), Closer: file}
	return body, minio.ObjectInfo{Size: info.Size(), ContentType: metadata.ContentType, ETag: metadata.ETag, LastModified: info.ModTime(), UserMetadata: metadata.Metadata}, nil
}

func (s *FileStore) Delete(ctx context.Context, key string) error {
	path, err := s.path(key)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Remove(path + ".meta"); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (s *FileStore) ListPage(ctx context.Context, prefix, cursor string, limit int) ([]ListedObject, string, error) {
	if limit <= 0 || limit > 1000 {
		limit = 1000
	}
	start := s.root
	if prefix != "" {
		var err error
		start, err = s.path(strings.TrimSuffix(prefix, "/"))
		if err != nil {
			return nil, "", err
		}
	}
	objects := make([]ListedObject, 0, limit)
	pageFull := errors.New("file listing page full")
	err := filepath.WalkDir(start, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) && path == start {
				return fs.SkipAll
			}
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		key, err := filepath.Rel(s.root, path)
		if err != nil {
			return err
		}
		key = filepath.ToSlash(key)
		if key <= cursor {
			return nil
		}
		objects = append(objects, ListedObject{Key: key, Size: info.Size(), LastModified: info.ModTime()})
		if len(objects) == limit {
			return pageFull
		}
		return nil
	})
	if err != nil && !errors.Is(err, pageFull) {
		return nil, "", err
	}
	next := ""
	if errors.Is(err, pageFull) {
		next = objects[len(objects)-1].Key
	}
	return objects, next, nil
}

type sectionReadCloser struct {
	io.Reader
	io.Closer
}
