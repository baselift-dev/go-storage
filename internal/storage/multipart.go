package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
)

const (
	maxMultipartPartSize          int64 = 5 << 30
	defaultMultipartPartsPageSize       = 1000
	maxMultipartPartsPageSize           = 1000
)

const (
	multipartLeaseDuration = 2 * time.Minute
	multipartLeaseRenewal  = 20 * time.Second
)

var (
	ErrMultipartBusy             = errors.New("multipart upload has an operation in progress")
	ErrInvalidMultipartPartsPage = errors.New("invalid multipart parts page")
)

type multipartLease struct {
	uploadID   string
	partNumber int
	token      uuid.UUID
}

type MultipartUpload struct {
	ID             string
	Bucket         string
	Name           string
	Version        string
	ContentType    string
	CacheControl   string
	Metadata       map[string]string
	CreatedAt      time.Time
	InProgressSize int64
	OwnerID        string
}

type MultipartPart struct {
	Number    int
	ETag      string
	Size      int64
	CreatedAt time.Time
}

// MultipartPartPage is one S3 ListParts page. NextPartNumberMarker is set only
// when IsTruncated is true and is the exclusive marker for the next query.
type MultipartPartPage struct {
	Parts                []MultipartPart
	IsTruncated          bool
	NextPartNumberMarker int
}

// MultipartUploadListEntry represents either one in-progress upload or a
// delimiter-collapsed common prefix. UploadID is deliberately retained for a
// prefix as well: S3 requires both continuation markers on a truncated page,
// even though a subsequent key marker skips the complete prefix group.
type MultipartUploadListEntry struct {
	Key       string
	UploadID  string
	CreatedAt time.Time
	IsPrefix  bool
}

type MultipartUploadPage struct {
	Entries            []MultipartUploadListEntry
	IsTruncated        bool
	NextKeyMarker      string
	NextUploadIDMarker string
}

// ListMultipartUploadsPage performs delimiter projection, caller visibility,
// keyset continuation, and LIMIT in PostgreSQL. Keeping all four operations in
// one query is important: limiting a superuser result before applying RLS or
// owner visibility can produce short/empty pages even when visible uploads
// remain, while collapsing prefixes after LIMIT can repeat a prefix forever.
func (s *Service) ListMultipartUploadsPage(ctx context.Context, claims auth.Claims, bucket, prefix, delimiter, keyMarker, uploadIDMarker string, limit int) (MultipartUploadPage, error) {
	if limit < 0 || limit > 1000 {
		return MultipartUploadPage{}, fmt.Errorf("max uploads must be between 0 and 1000")
	}
	// Native checks bucket existence internally and leaves upload visibility to
	// the request-scoped query. This prevents a missing bucket from looking like
	// a successful empty page without weakening multipart RLS.
	if _, err := s.getBucketConfigForUpload(ctx, bucket); err != nil {
		return MultipartUploadPage{}, err
	}

	entries := make([]MultipartUploadListEntry, 0, limit+1)
	ownerBypass := claims.Role == "service_role" && claims.Sub == ""
	err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			with projected as (
				select id,created_at,
					case
						when $3 <> '' and strpos(substr(key, char_length($2) + 1), $3) > 0 then
							$2 || substr(
								substr(key, char_length($2) + 1), 1,
								strpos(substr(key, char_length($2) + 1), $3) + char_length($3) - 1
							)
						else key
					end as entry_key,
					($3 <> '' and strpos(substr(key, char_length($2) + 1), $3) > 0) as is_prefix
				from storage.s3_multipart_uploads
				where bucket_id=$1
				  and key like $4 escape '\'
				  and ($7 or coalesce(owner_id,'')=$8)
			), prefix_entries as (
				select distinct on (entry_key collate "C")
					id,entry_key,created_at,true as is_prefix
				from projected
				where is_prefix
				order by entry_key collate "C",created_at,id collate "C"
			), entries as (
				select id,entry_key,created_at,is_prefix from prefix_entries
				union all
				select id,entry_key,created_at,false from projected where not is_prefix
			), marker as (
				select created_at
				from entries
				where not is_prefix
				  and entry_key collate "C"=$5::text collate "C"
				  and id collate "C"=$6::text collate "C"
				limit 1
			)
			select id,entry_key,created_at,is_prefix
			from entries
			where $5=''
			   or entry_key collate "C" > $5::text collate "C"
			   or (
				$6<>'' and not is_prefix
				and entry_key collate "C"=$5::text collate "C"
				and (
					(
						exists(select 1 from marker)
						and id collate "C" > $6::text collate "C"
						and (
							created_at > (select created_at from marker)
							or (created_at = (select created_at from marker) and id collate "C" > $6::text collate "C")
						)
					)
					or (not exists(select 1 from marker) and id collate "C" > $6::text collate "C")
				)
			   )
			order by entry_key collate "C",created_at,id collate "C"
			limit $9`, bucket, prefix, delimiter, escapeLike(prefix)+"%", keyMarker, uploadIDMarker, ownerBypass, claims.Sub, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var entry MultipartUploadListEntry
			if err := rows.Scan(&entry.UploadID, &entry.Key, &entry.CreatedAt, &entry.IsPrefix); err != nil {
				return err
			}
			entries = append(entries, entry)
		}
		return rows.Err()
	})
	if err != nil {
		return MultipartUploadPage{}, normalizeError(err)
	}

	page := MultipartUploadPage{Entries: entries, IsTruncated: len(entries) > limit}
	if page.IsTruncated {
		page.Entries = page.Entries[:limit]
		if limit > 0 {
			last := page.Entries[limit-1]
			page.NextKeyMarker = last.Key
			page.NextUploadIDMarker = last.UploadID
		}
	}
	return page, nil
}

// ListMultipartUploads is retained for internal callers that do not need S3
// pagination metadata. It is still database-bounded and never reads an entire
// bucket into memory.
func (s *Service) ListMultipartUploads(ctx context.Context, claims auth.Claims, bucket, prefix string) ([]MultipartUpload, error) {
	page, err := s.ListMultipartUploadsPage(ctx, claims, bucket, prefix, "", "", "", 1000)
	if err != nil {
		return nil, err
	}
	uploads := make([]MultipartUpload, 0, len(page.Entries))
	for _, entry := range page.Entries {
		uploads = append(uploads, MultipartUpload{ID: entry.UploadID, Bucket: bucket, Name: entry.Key, CreatedAt: entry.CreatedAt})
	}
	return uploads, nil
}

func (s *Service) CreateMultipart(ctx context.Context, claims auth.Claims, bucket, name, contentType, cacheControl string, metadata map[string]string) (MultipartUpload, error) {
	if err := ValidateObjectName(name); err != nil {
		return MultipartUpload{}, err
	}
	emptyFolder := IsEmptyFolderPlaceholder(name)
	bucketConfig, err := s.getBucketConfigForUpload(ctx, bucket)
	if err != nil {
		return MultipartUpload{}, err
	}
	if contentType == "" {
		contentType = mime.TypeByExtension(path.Ext(name))
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	if !emptyFolder && !mimeTypeAllowed(contentType, bucketConfig.AllowedMimeTypes) {
		return MultipartUpload{}, ErrMime
	}
	userMetadata := make(map[string]any, len(metadata))
	for key, value := range metadata {
		userMetadata[key] = value
	}
	if err := s.CheckUploadPermission(ctx, claims, bucket, name, claims.Sub, true, contentType, 0, userMetadata); err != nil {
		return MultipartUpload{}, err
	}
	backend, err := s.multipartBackend()
	if err != nil {
		return MultipartUpload{}, err
	}
	version := uuid.NewString()
	key := s.Key(bucket, name, version)
	uploadID, err := backend.BeginMultipart(ctx, key, contentType, cacheControl, map[string]string{"version": version})
	if err != nil {
		return MultipartUpload{}, fmt.Errorf("begin multipart upload: %w", err)
	}
	upload := MultipartUpload{
		ID: uploadID, Bucket: bucket, Name: name, Version: version,
		ContentType: contentType, CacheControl: cacheControl, Metadata: metadata, OwnerID: claims.Sub,
	}
	userRaw, _ := json.Marshal(metadata)
	metadataRaw, _ := json.Marshal(map[string]string{"mimetype": contentType, "cacheControl": cacheControl})
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			insert into storage.s3_multipart_uploads
			(id,in_progress_size,upload_signature,bucket_id,key,version,owner_id,user_metadata,metadata)
			values($1,0,'',$2,$3,$4,$5,$6,$7)`, uploadID, bucket, name, version, claims.Sub, userRaw, metadataRaw)
		return err
	})
	if err != nil {
		committed, found, lookupErr := s.findMultipartUploadSuper(ctx, uploadID)
		if lookupErr == nil && found && committed.Bucket == bucket && committed.Name == name && committed.Version == version && committed.OwnerID == claims.Sub {
			return committed, nil
		}
		// A failed fact lookup leaves the INSERT outcome unknown. Canceling
		// then could strand a committed metadata row that references this
		// provider upload, so only cancel after a conclusive absence/mismatch.
		if lookupErr == nil {
			_ = backend.CancelMultipart(ctx, key, uploadID)
		}
		return MultipartUpload{}, normalizeError(err)
	}
	return upload, nil
}

func (s *Service) PutMultipartPart(ctx context.Context, claims auth.Claims, id string, number int, body io.Reader) (MultipartPart, error) {
	return s.putMultipartPart(ctx, claims, id, "", "", number, body)
}

func (s *Service) PutMultipartPartForObject(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, number int, body io.Reader) (MultipartPart, error) {
	return s.putMultipartPart(ctx, claims, id, expectedBucket, expectedName, number, body)
}

// PutMultipartPartSizedForObject is the production HTTP path. A verified
// decoded length lets S3 stream directly to the provider; callers with an
// unknown length retain the bounded-disk compatibility path above.
func (s *Service) PutMultipartPartSizedForObject(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, number int, body io.Reader, size int64) (MultipartPart, error) {
	upload, limit, userMetadata, backend, err := s.prepareMultipartPart(ctx, claims, id, expectedBucket, expectedName, number)
	if err != nil {
		return MultipartPart{}, err
	}
	if size < 0 {
		return s.putMultipartPart(ctx, claims, id, expectedBucket, expectedName, number, body)
	}
	if size > maxMultipartPartSize || (limit != nil && size > *limit) {
		return MultipartPart{}, ErrSize
	}
	if err := s.CheckUploadPermission(ctx, claims, upload.Bucket, upload.Name, upload.OwnerID, true, upload.ContentType, size, userMetadata); err != nil {
		return MultipartPart{}, err
	}
	lease, err := s.acquireMultipartLease(ctx, claims, upload, number, "part")
	if err != nil {
		return MultipartPart{}, err
	}
	providerCtx, stopHeartbeat := s.heartbeatMultipartLease(ctx, lease)
	leaseReleased := false
	defer func() {
		stopHeartbeat()
		if !leaseReleased {
			s.releaseMultipartLease(ctx, lease)
		}
	}()
	limited := &io.LimitedReader{R: body, N: size + 1}
	counter := &countingReader{r: limited}
	result, err := backend.WriteMultipartPart(providerCtx, s.Key(upload.Bucket, upload.Name, upload.Version), id, number, counter, size)
	if err != nil {
		return MultipartPart{}, fmt.Errorf("write multipart part: %w", err)
	}
	if counter.n != size {
		return MultipartPart{}, fmt.Errorf("content length does not match multipart body")
	}
	var terminal [1]byte
	if n, readErr := counter.Read(terminal[:]); n != 0 || (readErr != nil && readErr != io.EOF) {
		if readErr != nil && readErr != io.EOF {
			return MultipartPart{}, readErr
		}
		return MultipartPart{}, fmt.Errorf("content length does not match multipart body")
	}
	part, err := s.persistMultipartPart(ctx, claims, upload, limit, lease, size, result)
	if err == nil {
		leaseReleased = true
	}
	return part, err
}

func (s *Service) putMultipartPart(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, number int, body io.Reader) (MultipartPart, error) {
	upload, limit, userMetadata, backend, err := s.prepareMultipartPart(ctx, claims, id, expectedBucket, expectedName, number)
	if err != nil {
		return MultipartPart{}, err
	}
	spoolLimit := maxMultipartPartSize
	if limit != nil && *limit < spoolLimit {
		spoolLimit = *limit
	}
	partFile, size, err := spoolMultipartPart(body, spoolLimit)
	if err != nil {
		return MultipartPart{}, err
	}
	defer func() {
		name := partFile.Name()
		_ = partFile.Close()
		_ = os.Remove(name)
	}()

	if err := s.CheckUploadPermission(ctx, claims, upload.Bucket, upload.Name, upload.OwnerID, true, upload.ContentType, size, userMetadata); err != nil {
		return MultipartPart{}, err
	}
	lease, err := s.acquireMultipartLease(ctx, claims, upload, number, "part")
	if err != nil {
		return MultipartPart{}, err
	}
	providerCtx, stopHeartbeat := s.heartbeatMultipartLease(ctx, lease)
	leaseReleased := false
	defer func() {
		stopHeartbeat()
		if !leaseReleased {
			s.releaseMultipartLease(ctx, lease)
		}
	}()
	if _, err := partFile.Seek(0, io.SeekStart); err != nil {
		return MultipartPart{}, err
	}
	result, err := backend.WriteMultipartPart(providerCtx, s.Key(upload.Bucket, upload.Name, upload.Version), id, number, partFile, size)
	if err != nil {
		return MultipartPart{}, fmt.Errorf("write multipart part: %w", err)
	}
	part, err := s.persistMultipartPart(ctx, claims, upload, limit, lease, size, result)
	if err == nil {
		leaseReleased = true
	}
	return part, err
}

func (s *Service) prepareMultipartPart(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, number int) (MultipartUpload, *int64, map[string]any, blob.MultipartStore, error) {
	if number < 1 || number > 10000 {
		return MultipartUpload{}, nil, nil, nil, fmt.Errorf("invalid multipart part number")
	}
	upload, err := s.getMultipartUpload(ctx, claims, id)
	if err != nil {
		return MultipartUpload{}, nil, nil, nil, err
	}
	if (expectedBucket != "" && upload.Bucket != expectedBucket) || (expectedName != "" && upload.Name != expectedName) {
		return MultipartUpload{}, nil, nil, nil, ErrNotFound
	}
	bucketConfig, err := s.getBucketConfigForUpload(ctx, upload.Bucket)
	if err != nil {
		return MultipartUpload{}, nil, nil, nil, err
	}
	limit := effectiveFileSizeLimit(s.tenantFileSizeLimit, bucketConfig.FileSizeLimit)
	if IsEmptyFolderPlaceholder(upload.Name) {
		zero := int64(0)
		limit = &zero
	}
	userMetadata := make(map[string]any, len(upload.Metadata))
	for key, value := range upload.Metadata {
		userMetadata[key] = value
	}
	if err := s.CheckUploadPermission(ctx, claims, upload.Bucket, upload.Name, upload.OwnerID, true, upload.ContentType, -1, userMetadata); err != nil {
		return MultipartUpload{}, nil, nil, nil, err
	}
	backend, err := s.multipartBackend()
	if err != nil {
		return MultipartUpload{}, nil, nil, nil, err
	}
	return upload, limit, userMetadata, backend, nil
}

func (s *Service) persistMultipartPart(ctx context.Context, claims auth.Claims, upload MultipartUpload, limit *int64, lease multipartLease, size int64, result minio.ObjectPart) (MultipartPart, error) {
	result.ETag = strings.Trim(result.ETag, "\"")
	persist := func() error {
		return s.db.Super(ctx, func(tx pgx.Tx) error {
			locked, scanErr := scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1 for update`, upload.ID))
			if scanErr != nil {
				return scanErr
			}
			if locked.Bucket != upload.Bucket || locked.Name != upload.Name || locked.Version != upload.Version {
				return ErrNotFound
			}
			if !internalUploadOwnerAllowed(claims, locked.OwnerID) {
				return ErrNotFound
			}
			owned, err := multipartLeaseOwnedTx(ctx, tx, lease)
			if err != nil {
				return err
			}
			if !owned {
				return ErrMultipartBusy
			}
			var oldSize int64
			if err := tx.QueryRow(ctx, `
			select coalesce((select size from storage.s3_multipart_uploads_parts
			where upload_id=$1 and part_number=$2),0)`, upload.ID, lease.partNumber).Scan(&oldSize); err != nil {
				return err
			}
			newProgress := locked.InProgressSize - oldSize + size
			if newProgress < 0 || (limit != nil && newProgress > *limit) {
				return ErrSize
			}
			if _, err := tx.Exec(ctx, `delete from storage.s3_multipart_uploads_parts where upload_id=$1 and part_number=$2`, upload.ID, lease.partNumber); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
			insert into storage.s3_multipart_uploads_parts
			(upload_id,size,part_number,bucket_id,key,etag,owner_id,version)
			values($1,$2,$3,$4,$5,$6,$7,$8)`, upload.ID, size, lease.partNumber, locked.Bucket, locked.Name, result.ETag, upload.OwnerID, locked.Version)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, "update storage.s3_multipart_uploads set in_progress_size=$2 where id=$1", upload.ID, newProgress); err != nil {
				return err
			}
			command, err := tx.Exec(ctx, `delete from storage.s3_multipart_upload_leases where upload_id=$1 and part_number=$2 and token=$3`, lease.uploadID, lease.partNumber, lease.token)
			if err != nil {
				return err
			}
			if command.RowsAffected() != 1 {
				return ErrMultipartBusy
			}
			return nil
		})
	}
	err := persist()
	if err != nil {
		committed, exact, lookupErr := s.findMultipartPartCommit(ctx, claims, upload, lease.partNumber, size, result.ETag)
		if lookupErr == nil && exact {
			return committed, nil
		}
		// A normal transaction error is known to have rolled back, while a lost
		// COMMIT acknowledgement is resolved by the fact check above. If the
		// lease is still ours, one retry closes the former case without allowing
		// a competing writer to publish a different ETag.
		if lookupErr == nil && s.multipartLeaseOwned(ctx, lease) {
			if retryErr := persist(); retryErr == nil {
				return MultipartPart{Number: lease.partNumber, ETag: result.ETag, Size: size}, nil
			}
		}
		return MultipartPart{}, normalizeError(err)
	}
	return MultipartPart{Number: lease.partNumber, ETag: result.ETag, Size: size}, nil
}

func (s *Service) findMultipartPartCommit(ctx context.Context, claims auth.Claims, upload MultipartUpload, number int, size int64, etag string) (MultipartPart, bool, error) {
	var part MultipartPart
	var ownerID, version string
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			select p.part_number,p.etag,p.size,p.created_at,coalesce(u.owner_id,''),u.version
			from storage.s3_multipart_uploads_parts p
			join storage.s3_multipart_uploads u on u.id=p.upload_id
			where p.upload_id=$1 and p.part_number=$2`, upload.ID, number).
			Scan(&part.Number, &part.ETag, &part.Size, &part.CreatedAt, &ownerID, &version)
	})
	if errors.Is(normalizeError(err), ErrNotFound) {
		return MultipartPart{}, false, nil
	}
	if err != nil {
		return MultipartPart{}, false, normalizeError(err)
	}
	exact := internalUploadOwnerAllowed(claims, ownerID) && version == upload.Version && part.Size == size && strings.Trim(part.ETag, "\"") == strings.Trim(etag, "\"")
	return part, exact, nil
}

func (s *Service) ListMultipartParts(ctx context.Context, claims auth.Claims, id string) ([]MultipartPart, error) {
	return s.ListMultipartPartsForObject(ctx, claims, id, "", "")
}

func (s *Service) ListMultipartPartsPage(ctx context.Context, claims auth.Claims, id string, partNumberMarker, maxParts int) (MultipartPartPage, error) {
	return s.ListMultipartPartsPageForObject(ctx, claims, id, "", "", partNumberMarker, maxParts)
}

// ListMultipartPartsPageForObject applies the exclusive part-number marker and
// LIMIT in PostgreSQL. maxParts=0 selects the AWS/native default of 1000; an
// explicit HTTP max-parts=0 must be rejected by the protocol parser before
// calling this method.
func (s *Service) ListMultipartPartsPageForObject(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, partNumberMarker, maxParts int) (MultipartPartPage, error) {
	if partNumberMarker < 0 || partNumberMarker > 10000 {
		return MultipartPartPage{}, fmt.Errorf("%w: part-number-marker must be between 0 and 10000", ErrInvalidMultipartPartsPage)
	}
	if maxParts == 0 {
		maxParts = defaultMultipartPartsPageSize
	}
	if maxParts < 1 || maxParts > maxMultipartPartsPageSize {
		return MultipartPartPage{}, fmt.Errorf("%w: max-parts must be between 1 and 1000", ErrInvalidMultipartPartsPage)
	}
	upload, err := s.getMultipartUpload(ctx, claims, id)
	if err != nil {
		return MultipartPartPage{}, err
	}
	if (expectedBucket != "" && upload.Bucket != expectedBucket) || (expectedName != "" && upload.Name != expectedName) {
		return MultipartPartPage{}, ErrNotFound
	}

	parts := make([]MultipartPart, 0, maxParts+1)
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			select part_number,etag,size,created_at
			from storage.s3_multipart_uploads_parts
			where upload_id=$1 and part_number>$2
			order by part_number
			limit $3`, id, partNumberMarker, maxParts+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var part MultipartPart
			if err := rows.Scan(&part.Number, &part.ETag, &part.Size, &part.CreatedAt); err != nil {
				return err
			}
			parts = append(parts, part)
		}
		return rows.Err()
	})
	if err != nil {
		return MultipartPartPage{}, normalizeError(err)
	}

	page := MultipartPartPage{Parts: parts, IsTruncated: len(parts) > maxParts}
	if page.IsTruncated {
		page.Parts = page.Parts[:maxParts]
		page.NextPartNumberMarker = page.Parts[len(page.Parts)-1].Number
	}
	return page, nil
}

func (s *Service) ListMultipartPartsForObject(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string) ([]MultipartPart, error) {
	upload, err := s.getMultipartUpload(ctx, claims, id)
	if err != nil {
		return nil, err
	}
	if (expectedBucket != "" && upload.Bucket != expectedBucket) || (expectedName != "" && upload.Name != expectedName) {
		return nil, ErrNotFound
	}
	parts := []MultipartPart{}
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			select part_number,etag,size,created_at from storage.s3_multipart_uploads_parts
			where upload_id=$1 order by part_number`, id)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var part MultipartPart
			if err := rows.Scan(&part.Number, &part.ETag, &part.Size, &part.CreatedAt); err != nil {
				return err
			}
			parts = append(parts, part)
		}
		return rows.Err()
	})
	return parts, normalizeError(err)
}

func (s *Service) CompleteMultipart(ctx context.Context, claims auth.Claims, id string) (Object, error) {
	return s.CompleteMultipartWithParts(ctx, claims, id, "", "", nil)
}

// CompleteMultipartWithParts completes exactly the parts supplied by the S3
// request. An empty selection retains AWS/native compatibility by selecting
// every persisted part; a non-empty selection must be strictly increasing and
// match both the stored part number and ETag.
func (s *Service) CompleteMultipartWithParts(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string, requested []MultipartPart) (Object, error) {
	backend, err := s.multipartBackend()
	if err != nil {
		return Object{}, err
	}
	preflight, err := s.getMultipartUpload(ctx, claims, id)
	if err != nil {
		return Object{}, err
	}
	if (expectedBucket != "" && preflight.Bucket != expectedBucket) || (expectedName != "" && preflight.Name != expectedName) {
		return Object{}, ErrNotFound
	}
	lease, err := s.acquireMultipartLease(ctx, claims, preflight, 0, "complete")
	if err != nil {
		return Object{}, err
	}
	providerCtx, stopHeartbeat := s.heartbeatMultipartLease(ctx, lease)
	leaseReleased := false
	defer func() {
		stopHeartbeat()
		if !leaseReleased {
			s.releaseMultipartLease(ctx, lease)
		}
	}()
	upload, completeParts, total, err := s.snapshotMultipartCompletion(ctx, claims, preflight, lease, requested)
	if err != nil {
		return Object{}, err
	}
	userMetadata := make(map[string]any, len(preflight.Metadata))
	for key, value := range preflight.Metadata {
		userMetadata[key] = value
	}
	if err := s.CheckUploadPermission(ctx, claims, upload.Bucket, upload.Name, upload.OwnerID, true, upload.ContentType, total, userMetadata); err != nil {
		return Object{}, err
	}
	key := s.Key(upload.Bucket, upload.Name, upload.Version)
	finishResult, finishErr := backend.FinishMultipart(providerCtx, key, id, completeParts)
	if finishErr != nil {
		// A lost provider COMMIT acknowledgement leaves the exact version
		// present while the provider has forgotten the upload ID. Adopt only
		// when the completed physical object has the expected size.
		body, info, getErr := s.blobs.Get(ctx, key)
		if getErr != nil {
			return Object{}, fmt.Errorf("finish multipart upload: %w", finishErr)
		}
		_ = body.Close()
		if info.Size != total {
			return Object{}, fmt.Errorf("finish multipart upload: %w", finishErr)
		}
		finishResult.ETag = info.ETag
	}

	var object Object
	var queued bool
	var cleanupQueued bool
	var previousVersion string
	var previousExisted bool
	lifecycleType := "ObjectCreated:Post"
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		locked, scanErr := scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1 for update`, id))
		if scanErr != nil {
			return scanErr
		}
		if locked.Bucket != upload.Bucket || locked.Name != upload.Name || locked.Version != upload.Version || !internalUploadOwnerAllowed(claims, locked.OwnerID) {
			return ErrNotFound
		}
		owned, leaseErr := multipartLeaseOwnedTx(ctx, tx, lease)
		if leaseErr != nil {
			return leaseErr
		}
		if !owned {
			return ErrMultipartBusy
		}
		if err := lockObjectTx(ctx, tx, upload.Bucket, upload.Name); err != nil {
			return err
		}
		var previous pgtype.Text
		previousErr := tx.QueryRow(ctx, `select version from storage.objects where bucket_id=$1 and name=$2 for update`, upload.Bucket, upload.Name).Scan(&previous)
		if previousErr != nil && !errors.Is(previousErr, pgx.ErrNoRows) {
			return previousErr
		}
		if previousErr == nil {
			previousExisted = true
			lifecycleType = "ObjectCreated:Put"
			if previous.Valid {
				previousVersion = previous.String
			}
		}
		metadata := uploadedObjectMetadata(total, upload.ContentType, upload.CacheControl, finishResult.ETag)
		metadataRaw, _ := json.Marshal(metadata)
		userRaw, _ := json.Marshal(upload.Metadata)
		ownerUUID := nullableOwnerUUID(upload.OwnerID)
		row := tx.QueryRow(ctx, `
			insert into storage.objects (bucket_id,name,metadata,user_metadata,version,owner,owner_id)
			values($1,$2,$3,$4,$5,$6,$7)
			on conflict(bucket_id,name) do update set
			  metadata=excluded.metadata,user_metadata=excluded.user_metadata,
			  version=excluded.version,updated_at=now(),owner=excluded.owner,owner_id=excluded.owner_id
			returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at`,
			upload.Bucket, upload.Name, metadataRaw, userRaw, upload.Version, ownerUUID, upload.OwnerID)
		if err := scanObject(row, &object); err != nil {
			return err
		}
		if previousExisted && previousVersion != "" && previousVersion != object.Version {
			var cleanupErr error
			cleanupQueued, cleanupErr = s.enqueueObjectDeleteTx(ctx, tx, ObjectDeleteEvent{BucketID: upload.Bucket, Name: upload.Name, Version: previousVersion})
			if cleanupErr != nil {
				return cleanupErr
			}
		}
		if _, err := tx.Exec(ctx, "delete from storage.s3_multipart_uploads where id=$1", id); err != nil {
			return err
		}
		var queueErr error
		queued, queueErr = s.enqueueLifecycleTx(ctx, tx, LifecycleEvent{
			Type: lifecycleType, BucketID: upload.Bucket, Name: upload.Name,
			Version: object.Version, Metadata: object.Metadata, UploadType: "s3",
		})
		return queueErr
	})
	if err != nil {
		// The provider completion is already durable. A lost PostgreSQL commit
		// acknowledgement is successful only when the exact preallocated
		// version can be proven present in metadata. Never delete the provider
		// object while the metadata outcome is unknown.
		committed, found, lookupErr := s.findObjectSuper(ctx, upload.Bucket, upload.Name)
		if lookupErr == nil && found && committed.Version == upload.Version {
			leaseReleased = true
			return committed, nil
		}
		return Object{}, normalizeError(err)
	}
	leaseReleased = true
	if previousExisted && previousVersion != "" && previousVersion != object.Version && !cleanupQueued {
		var queueErr error
		cleanupQueued, queueErr = s.enqueueObjectDelete(ctx, ObjectDeleteEvent{BucketID: upload.Bucket, Name: upload.Name, Version: previousVersion})
		if queueErr != nil {
			return Object{}, fmt.Errorf("multipart object was committed but previous-version cleanup enqueue failed: %w", queueErr)
		}
	}
	if !queued {
		if queueErr := s.emitLifecycle(ctx, LifecycleEvent{Type: lifecycleType, BucketID: upload.Bucket, Name: upload.Name, Version: object.Version, Metadata: object.Metadata, UploadType: "s3"}); queueErr != nil {
			return Object{}, fmt.Errorf("multipart object was committed but lifecycle enqueue failed: %w", queueErr)
		}
	}
	if previousExisted && previousVersion != object.Version && !cleanupQueued {
		_ = s.blobs.Delete(ctx, s.Key(upload.Bucket, upload.Name, previousVersion))
	}
	return object, nil
}

// snapshotMultipartCompletion holds the metadata row lock only while taking a
// consistent part snapshot. Provider completion is deliberately performed
// after this transaction commits so a slow object store cannot exhaust the
// PostgreSQL connection pool.
func (s *Service) snapshotMultipartCompletion(ctx context.Context, claims auth.Claims, preflight MultipartUpload, lease multipartLease, requested []MultipartPart) (MultipartUpload, []minio.CompletePart, int64, error) {
	var upload MultipartUpload
	var completeParts []minio.CompletePart
	var total int64
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var scanErr error
		upload, scanErr = scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1 for update`, preflight.ID))
		if scanErr != nil {
			return scanErr
		}
		if upload.Bucket != preflight.Bucket || upload.Name != preflight.Name || upload.Version != preflight.Version || !internalUploadOwnerAllowed(claims, upload.OwnerID) {
			return ErrNotFound
		}
		owned, leaseErr := multipartLeaseOwnedTx(ctx, tx, lease)
		if leaseErr != nil {
			return leaseErr
		}
		if !owned {
			return ErrMultipartBusy
		}
		rows, queryErr := tx.Query(ctx, `
			select part_number,etag,size from storage.s3_multipart_uploads_parts
			where upload_id=$1 order by part_number`, upload.ID)
		if queryErr != nil {
			return queryErr
		}
		defer rows.Close()
		stored := []MultipartPart{}
		for rows.Next() {
			var part MultipartPart
			if err := rows.Scan(&part.Number, &part.ETag, &part.Size); err != nil {
				return err
			}
			stored = append(stored, part)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		selected, selectErr := selectMultipartCompletionParts(stored, requested)
		if selectErr != nil {
			return selectErr
		}
		if len(selected) == 0 {
			return fmt.Errorf("multipart upload has no parts")
		}
		completeParts = make([]minio.CompletePart, 0, len(selected))
		for index, part := range selected {
			if index < len(selected)-1 && part.Size < 5<<20 {
				return fmt.Errorf("multipart part %d is smaller than 5 MiB", part.Number)
			}
			completeParts = append(completeParts, minio.CompletePart{PartNumber: part.Number, ETag: part.ETag})
			total += part.Size
		}
		return nil
	})
	if err != nil {
		return MultipartUpload{}, nil, 0, normalizeError(err)
	}
	return upload, completeParts, total, nil
}

func (s *Service) AbortMultipart(ctx context.Context, claims auth.Claims, id string) error {
	return s.AbortMultipartForObject(ctx, claims, id, "", "")
}

func (s *Service) AbortMultipartForObject(ctx context.Context, claims auth.Claims, id, expectedBucket, expectedName string) error {
	backend, err := s.multipartBackend()
	if err != nil {
		return err
	}
	preflight, err := s.getMultipartUpload(ctx, claims, id)
	if err != nil {
		return err
	}
	if (expectedBucket != "" && preflight.Bucket != expectedBucket) || (expectedName != "" && preflight.Name != expectedName) {
		return ErrNotFound
	}
	userMetadata := make(map[string]any, len(preflight.Metadata))
	for key, value := range preflight.Metadata {
		userMetadata[key] = value
	}
	if err := s.CheckUploadPermission(ctx, claims, preflight.Bucket, preflight.Name, preflight.OwnerID, true, preflight.ContentType, preflight.InProgressSize, userMetadata); err != nil {
		return err
	}
	lease, err := s.acquireMultipartLease(ctx, claims, preflight, 0, "abort")
	if err != nil {
		return err
	}
	providerCtx, stopHeartbeat := s.heartbeatMultipartLease(ctx, lease)
	leaseReleased := false
	defer func() {
		stopHeartbeat()
		if !leaseReleased {
			s.releaseMultipartLease(ctx, lease)
		}
	}()
	// Provider I/O must not run while a PostgreSQL transaction/row lock is
	// held. A concurrent completion is reconciled by the subsequent identity
	// check; both S3 and the file backend make cancellation idempotent.
	if err := backend.CancelMultipart(providerCtx, s.Key(preflight.Bucket, preflight.Name, preflight.Version), id); err != nil {
		return fmt.Errorf("abort multipart upload: %w", err)
	}
	finalize := func() error {
		return s.db.Super(ctx, func(tx pgx.Tx) error {
			upload, err := scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1 for update`, id))
			if err != nil {
				return err
			}
			if upload.Bucket != preflight.Bucket || upload.Name != preflight.Name || upload.Version != preflight.Version || !internalUploadOwnerAllowed(claims, upload.OwnerID) {
				return ErrNotFound
			}
			owned, err := multipartLeaseOwnedTx(ctx, tx, lease)
			if err != nil {
				return err
			}
			if !owned {
				return ErrMultipartBusy
			}
			command, err := tx.Exec(ctx, "delete from storage.s3_multipart_uploads where id=$1", id)
			if err != nil {
				return err
			}
			if command.RowsAffected() == 0 {
				return ErrNotFound
			}
			return nil
		})
	}
	if err := finalize(); err != nil {
		// Cancellation is idempotent. Resolve a lost COMMIT acknowledgement by
		// checking row absence, otherwise retry the short metadata delete once
		// while this operation still owns the durable terminal lease.
		_, found, lookupErr := s.findMultipartUploadSuper(ctx, id)
		if lookupErr == nil && !found {
			leaseReleased = true
			return nil
		}
		if lookupErr == nil && s.multipartLeaseOwned(ctx, lease) {
			if retryErr := finalize(); retryErr == nil {
				leaseReleased = true
				return nil
			}
		}
		return normalizeError(err)
	}
	leaseReleased = true
	return nil
}

func (s *Service) acquireMultipartLease(ctx context.Context, claims auth.Claims, preflight MultipartUpload, partNumber int, kind string) (multipartLease, error) {
	if (partNumber == 0 && kind != "complete" && kind != "abort") || (partNumber > 0 && kind != "part") {
		return multipartLease{}, fmt.Errorf("invalid multipart lease")
	}
	lease := multipartLease{uploadID: preflight.ID, partNumber: partNumber, token: uuid.New()}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		upload, err := scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1 for update`, preflight.ID))
		if err != nil {
			return err
		}
		if upload.Bucket != preflight.Bucket || upload.Name != preflight.Name || upload.Version != preflight.Version || !internalUploadOwnerAllowed(claims, upload.OwnerID) {
			return ErrNotFound
		}
		if _, err := tx.Exec(ctx, `delete from storage.s3_multipart_upload_leases where upload_id=$1 and expires_at <= now()`, preflight.ID); err != nil {
			return err
		}
		if partNumber == 0 {
			var active bool
			if err := tx.QueryRow(ctx, `select exists(select 1 from storage.s3_multipart_upload_leases where upload_id=$1)`, preflight.ID).Scan(&active); err != nil {
				return err
			}
			if active {
				return ErrMultipartBusy
			}
		} else {
			var terminal bool
			if err := tx.QueryRow(ctx, `select exists(select 1 from storage.s3_multipart_upload_leases where upload_id=$1 and part_number=0)`, preflight.ID).Scan(&terminal); err != nil {
				return err
			}
			if terminal {
				return ErrMultipartBusy
			}
		}
		command, err := tx.Exec(ctx, `
			insert into storage.s3_multipart_upload_leases(upload_id,part_number,token,kind,expires_at)
			values($1,$2,$3,$4,now()+make_interval(secs => $5))
			on conflict(upload_id,part_number) do nothing`, preflight.ID, partNumber, lease.token, kind, int(multipartLeaseDuration/time.Second))
		if err != nil {
			return err
		}
		if command.RowsAffected() != 1 {
			return ErrMultipartBusy
		}
		return nil
	})
	return lease, normalizeError(err)
}

func (s *Service) heartbeatMultipartLease(ctx context.Context, lease multipartLease) (context.Context, func()) {
	providerCtx, cancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	done := make(chan struct{})
	var once sync.Once
	go func() {
		defer close(done)
		ticker := time.NewTicker(multipartLeaseRenewal)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-providerCtx.Done():
				return
			case <-ticker.C:
				if !s.renewMultipartLease(providerCtx, lease) {
					cancel()
					return
				}
			}
		}
	}()
	return providerCtx, func() {
		once.Do(func() {
			// Cancellation must happen before waiting. The renewal goroutine may
			// currently be blocked acquiring a connection or executing SQL with
			// providerCtx; canceling first breaks that wait instead of deadlocking
			// this request's deferred cleanup.
			cancel()
			close(stop)
			<-done
		})
	}
}

func (s *Service) renewMultipartLease(ctx context.Context, lease multipartLease) bool {
	renewed := false
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		command, err := tx.Exec(ctx, `
			update storage.s3_multipart_upload_leases
			set expires_at=now()+make_interval(secs => $4)
			where upload_id=$1 and part_number=$2 and token=$3
			  and expires_at > clock_timestamp()`, lease.uploadID, lease.partNumber, lease.token, int(multipartLeaseDuration/time.Second))
		if err == nil {
			renewed = command.RowsAffected() == 1
		}
		return err
	})
	return err == nil && renewed
}

func (s *Service) multipartLeaseOwned(ctx context.Context, lease multipartLease) bool {
	owned := false
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		owned, err = multipartLeaseOwnedTx(ctx, tx, lease)
		return err
	})
	return err == nil && owned
}

func multipartLeaseOwnedTx(ctx context.Context, tx pgx.Tx, lease multipartLease) (bool, error) {
	var owned bool
	err := tx.QueryRow(ctx, `
		select exists(select 1 from storage.s3_multipart_upload_leases
		where upload_id=$1 and part_number=$2 and token=$3
		  and expires_at > clock_timestamp())`, lease.uploadID, lease.partNumber, lease.token).Scan(&owned)
	return owned, err
}

func (s *Service) releaseMultipartLease(ctx context.Context, lease multipartLease) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = s.db.Super(releaseCtx, func(tx pgx.Tx) error {
		_, err := tx.Exec(releaseCtx, `delete from storage.s3_multipart_upload_leases where upload_id=$1 and part_number=$2 and token=$3`, lease.uploadID, lease.partNumber, lease.token)
		return err
	})
}

func (s *Service) multipartBackend() (blob.MultipartStore, error) {
	backend, ok := s.blobs.(blob.MultipartStore)
	if !ok {
		return nil, fmt.Errorf("blob backend does not support multipart uploads")
	}
	return backend, nil
}

func (s *Service) getMultipartUpload(ctx context.Context, claims auth.Claims, id string) (MultipartUpload, error) {
	upload, found, err := s.findMultipartUploadSuper(ctx, id)
	if err != nil {
		return MultipartUpload{}, err
	}
	if !found || !internalUploadOwnerAllowed(claims, upload.OwnerID) {
		return MultipartUpload{}, ErrNotFound
	}
	return upload, nil
}

func (s *Service) findMultipartUploadSuper(ctx context.Context, id string) (MultipartUpload, bool, error) {
	var upload MultipartUpload
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var err error
		upload, err = scanMultipartUpload(tx.QueryRow(ctx, `
			select id,bucket_id,key,version,user_metadata,metadata,created_at,in_progress_size,coalesce(owner_id,'')
			from storage.s3_multipart_uploads where id=$1`, id))
		return err
	})
	if errors.Is(normalizeError(err), ErrNotFound) {
		return MultipartUpload{}, false, nil
	}
	if err != nil {
		return MultipartUpload{}, false, normalizeError(err)
	}
	return upload, true, nil
}

func scanMultipartUpload(row rowScanner) (MultipartUpload, error) {
	var upload MultipartUpload
	var userRaw, metadataRaw []byte
	err := row.Scan(&upload.ID, &upload.Bucket, &upload.Name, &upload.Version, &userRaw, &metadataRaw, &upload.CreatedAt, &upload.InProgressSize, &upload.OwnerID)
	if err != nil {
		return MultipartUpload{}, err
	}
	decodeMultipartMetadata(&upload, userRaw, metadataRaw)
	return upload, nil
}

func decodeMultipartMetadata(upload *MultipartUpload, userRaw, metadataRaw []byte) {
	upload.Metadata = map[string]string{}
	_ = json.Unmarshal(userRaw, &upload.Metadata)
	values := map[string]string{}
	_ = json.Unmarshal(metadataRaw, &values)
	upload.ContentType = values["mimetype"]
	if upload.ContentType == "" {
		upload.ContentType = "application/octet-stream"
	}
	upload.CacheControl = values["cacheControl"]
}

func selectMultipartCompletionParts(stored, requested []MultipartPart) ([]MultipartPart, error) {
	byNumber := make(map[int]MultipartPart, len(stored))
	for _, part := range stored {
		if _, duplicate := byNumber[part.Number]; duplicate {
			return nil, fmt.Errorf("multipart upload contains duplicate part %d", part.Number)
		}
		part.ETag = strings.Trim(part.ETag, "\"")
		byNumber[part.Number] = part
	}
	if len(requested) == 0 {
		return stored, nil
	}
	selected := make([]MultipartPart, 0, len(requested))
	last := 0
	for _, request := range requested {
		request.ETag = strings.TrimSpace(strings.Trim(request.ETag, "\""))
		if request.Number < 1 || request.Number > 10000 || request.Number <= last || request.ETag == "" {
			return nil, fmt.Errorf("multipart completion parts must be strictly increasing with an ETag")
		}
		last = request.Number
		part, ok := byNumber[request.Number]
		if !ok {
			return nil, fmt.Errorf("multipart part %d is missing", request.Number)
		}
		if part.ETag != request.ETag {
			return nil, fmt.Errorf("multipart part %d ETag does not match", request.Number)
		}
		selected = append(selected, part)
	}
	return selected, nil
}

func internalUploadOwnerAllowed(claims auth.Claims, owner string) bool {
	if owner == claims.Sub {
		return true
	}
	// An unscoped service key is the operator-level escape hatch. Signed object
	// tokens carry their bound owner as sub and therefore do not take this path.
	return claims.Role == "service_role" && claims.Sub == ""
}

func mimeTypeAllowed(contentType string, allowed []string) bool {
	if len(allowed) == 0 {
		return true
	}
	requested := strings.Split(contentType, "/")
	if len(requested) < 2 {
		return false
	}
	for _, candidate := range allowed {
		if candidate == contentType {
			return true
		}
		parts := strings.Split(candidate, "/")
		if len(parts) >= 2 && parts[0] == requested[0] && parts[1] == "*" {
			return true
		}
	}
	return false
}

func spoolMultipartPart(body io.Reader, maximum int64) (*os.File, int64, error) {
	if maximum < 0 {
		return nil, 0, ErrSize
	}
	file, err := os.CreateTemp("", "go-storage-multipart-part-*")
	if err != nil {
		return nil, 0, err
	}
	cleanup := func() {
		name := file.Name()
		_ = file.Close()
		_ = os.Remove(name)
	}
	reader := io.Reader(body)
	if maximum < int64(^uint64(0)>>1) {
		reader = &io.LimitedReader{R: body, N: maximum + 1}
	}
	written, err := io.Copy(file, reader)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	if written > maximum {
		cleanup()
		return nil, 0, ErrSize
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		cleanup()
		return nil, 0, err
	}
	return file, written, nil
}
