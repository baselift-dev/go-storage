package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/auth"
)

var (
	ErrOffset        = errors.New("upload offset conflict")
	ErrUploadExpired = errors.New("upload resource has expired")
)

type ResumableUpload struct {
	ID           string
	Bucket       string
	Name         string
	Length       int64
	Offset       int64
	ContentType  string
	CacheControl string
	Upsert       bool
	Version      string
	Completed    bool
	Terminating  bool
	OwnerID      string
	UserMetadata map[string]any
	ExpiresAt    time.Time
}

type resumableChunk struct {
	Offset int64
	Size   int64
	Key    string
}

func (s *Service) CreateResumable(ctx context.Context, claims auth.Claims, bucket, name string, length int64, contentType, cacheControl string, upsert bool, initial []byte) (ResumableUpload, error) {
	var initialReader io.Reader
	if len(initial) > 0 {
		initialReader = bytes.NewReader(initial)
	}
	return s.CreateResumableStream(ctx, claims, bucket, name, length, contentType, cacheControl, upsert, initialReader)
}

// CreateResumableStream is the streaming TUS create path. Callers should pass
// the request body directly; CreateResumable remains as a compatibility
// wrapper for existing in-process users with an already-materialized prefix.
func (s *Service) CreateResumableStream(ctx context.Context, claims auth.Claims, bucket, name string, length int64, contentType, cacheControl string, upsert bool, initial io.Reader) (ResumableUpload, error) {
	return s.CreateResumableStreamWithUserMetadata(ctx, claims, bucket, name, length, contentType, cacheControl, upsert, nil, initial)
}

// CreateResumableStreamWithUserMetadata retains TUS Upload-Metadata for every
// authorization probe and for the final storage.objects row. The compatibility
// wrapper above keeps existing in-process callers source compatible.
func (s *Service) CreateResumableStreamWithUserMetadata(ctx context.Context, claims auth.Claims, bucket, name string, length int64, contentType, cacheControl string, upsert bool, userMetadata map[string]any, initial io.Reader) (ResumableUpload, error) {
	if err := ValidateObjectName(name); err != nil {
		return ResumableUpload{}, err
	}
	emptyFolder := IsEmptyFolderPlaceholder(name)
	if length < 0 {
		return ResumableUpload{}, ErrSize
	}
	if emptyFolder && length > 0 {
		return ResumableUpload{}, ErrSize
	}
	if s.tenantFileSizeLimit != nil && length > *s.tenantFileSizeLimit {
		return ResumableUpload{}, ErrSize
	}
	config, err := s.getBucketConfigForUpload(ctx, bucket)
	if err != nil {
		return ResumableUpload{}, err
	}
	if config.FileSizeLimit != nil && length > *config.FileSizeLimit {
		return ResumableUpload{}, ErrSize
	}
	if !emptyFolder && !mimeTypeAllowed(contentType, config.AllowedMimeTypes) {
		return ResumableUpload{}, ErrMime
	}
	if err := s.CheckUploadPermission(ctx, claims, bucket, name, claims.Sub, upsert, contentType, length, userMetadata); err != nil {
		return ResumableUpload{}, err
	}
	id := uuid.NewString()
	upload := ResumableUpload{ID: id, Bucket: bucket, Name: name, Length: length, ContentType: contentType, CacheControl: cacheControl, Upsert: upsert, Version: uuid.NewString(), OwnerID: claims.Sub, UserMetadata: userMetadata, ExpiresAt: time.Now().Add(s.tusExpiry).UTC()}
	var userMetadataJSON []byte
	if userMetadata != nil {
		userMetadataJSON, err = json.Marshal(userMetadata)
		if err != nil {
			return ResumableUpload{}, fmt.Errorf("marshal resumable user metadata: %w", err)
		}
	}
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			insert into storage.tus_uploads
			(id,bucket_id,object_name,upload_length,upload_offset,content,content_type,cache_control,upsert,version,owner_id,user_metadata,expires_at)
			values($1,$2,$3,$4,0,''::bytea,$5,$6,$7,$8,$9,$10::jsonb,$11)`, id, bucket, name, length, contentType, cacheControl, upsert, upload.Version, upload.OwnerID, userMetadataJSON, upload.ExpiresAt)
		return err
	})
	if err != nil {
		return ResumableUpload{}, normalizeError(err)
	}
	if initial != nil {
		upload, err = s.AppendResumable(ctx, claims, id, 0, initial)
		if err != nil {
			// The chunk/offset may already be durable while finalization failed.
			// Retain the upload so an empty terminal retry can converge.
			return ResumableUpload{}, err
		}
	} else if length == 0 {
		if _, err := s.finishResumable(ctx, claims, upload); err != nil {
			return ResumableUpload{}, err
		}
	}
	return upload, nil
}

func (s *Service) GetResumable(ctx context.Context, claims auth.Claims, id string) (ResumableUpload, error) {
	var upload ResumableUpload
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		return scanResumable(tx.QueryRow(ctx, `
			select id::text,bucket_id,object_name,upload_length,upload_offset,content_type,cache_control,upsert,version,completed_at is not null,terminating_at is not null,coalesce(owner_id,''),user_metadata,expires_at
			from storage.tus_uploads where id=$1`, id), &upload)
	})
	if err != nil {
		return ResumableUpload{}, normalizeError(err)
	}
	if !internalUploadOwnerAllowed(claims, upload.OwnerID) {
		return ResumableUpload{}, ErrNotFound
	}
	if upload.Terminating {
		return ResumableUpload{}, ErrNotFound
	}
	if !upload.Completed && !upload.ExpiresAt.After(time.Now()) {
		return ResumableUpload{}, ErrUploadExpired
	}
	return upload, nil
}

func (s *Service) AppendResumable(ctx context.Context, claims auth.Claims, id string, expected int64, body io.Reader) (ResumableUpload, error) {
	if err := s.acquireTUSUpload(ctx); err != nil {
		return ResumableUpload{}, err
	}
	defer s.releaseTUSUpload()
	upload, err := s.GetResumable(ctx, claims, id)
	if err != nil {
		return ResumableUpload{}, err
	}
	if expected != upload.Offset {
		return ResumableUpload{}, ErrOffset
	}
	remaining := upload.Length - upload.Offset
	if remaining < 0 {
		return ResumableUpload{}, ErrSize
	}
	if remaining == 0 {
		var probe [1]byte
		n, readErr := body.Read(probe[:])
		if n != 0 {
			return ResumableUpload{}, ErrSize
		}
		if readErr != nil && readErr != io.EOF {
			return ResumableUpload{}, readErr
		}
		if !upload.Completed {
			if _, err := s.finishResumable(ctx, claims, upload); err != nil {
				return ResumableUpload{}, err
			}
			upload.Completed = true
		}
		return upload, nil
	}
	if err := s.CheckUploadPermission(ctx, claims, upload.Bucket, upload.Name, upload.OwnerID, upload.Upsert, upload.ContentType, upload.Length, upload.UserMetadata); err != nil {
		return ResumableUpload{}, err
	}

	// The HTTP layer tells us the chunk's length when the request carried Content-Length (see
	// SizedBody). Passing it on matters: for a stream of unknown length the S3 client reserves
	// a part buffer sized for the largest possible object (about 528 MiB) on every call, so each
	// PATCH used to cost that much memory and the time to zero it. With the length known, a
	// chunk is written as one PUT with no buffer at all, and a chunk longer than what the
	// upload still accepts is refused before anything is read.
	size := int64(-1)
	if known, ok := body.(interface{ KnownSize() int64 }); ok {
		size = known.KnownSize()
	}
	if size > remaining {
		return ResumableUpload{}, ErrSize
	}
	if size == 0 {
		return upload, nil
	}
	chunkID := uuid.NewString()
	key := s.tusStagingKey(id, expected, chunkID)
	reader := io.Reader(body)
	if remaining < int64(^uint64(0)>>1) {
		reader = &io.LimitedReader{R: body, N: remaining + 1}
	}
	counter := &countingReader{r: reader}
	if _, err := s.blobs.Put(ctx, key, counter, size, "application/octet-stream", map[string]string{"tus-upload-id": id}); err != nil {
		_ = s.blobs.Delete(ctx, key)
		return ResumableUpload{}, fmt.Errorf("write resumable chunk: %w", err)
	}
	if counter.n > remaining {
		_ = s.blobs.Delete(ctx, key)
		return ResumableUpload{}, ErrSize
	}
	if counter.n == 0 {
		_ = s.blobs.Delete(ctx, key)
		return upload, nil
	}

	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := scanResumable(tx.QueryRow(ctx, `
			select id::text,bucket_id,object_name,upload_length,upload_offset,content_type,cache_control,upsert,version,completed_at is not null,terminating_at is not null,coalesce(owner_id,''),user_metadata,expires_at
			from storage.tus_uploads where id=$1 for update`, id), &upload); err != nil {
			return err
		}
		if !internalUploadOwnerAllowed(claims, upload.OwnerID) || upload.Terminating {
			return ErrNotFound
		}
		if !upload.Completed && !upload.ExpiresAt.After(time.Now()) {
			return ErrUploadExpired
		}
		if expected != upload.Offset {
			return ErrOffset
		}
		if upload.Offset+counter.n > upload.Length {
			return ErrSize
		}
		if _, err := tx.Exec(ctx, `
			insert into storage.tus_upload_chunks(upload_id,chunk_offset,size,object_key)
			values($1,$2,$3,$4)`, id, upload.Offset, counter.n, key); err != nil {
			return err
		}
		upload.Offset += counter.n
		_, err := tx.Exec(ctx, "update storage.tus_uploads set upload_offset=$2 where id=$1", id, upload.Offset)
		return err
	})
	if err != nil {
		committed, exact, lookupErr := s.findResumableChunkCommit(ctx, claims, id, expected, counter.n, key)
		if lookupErr == nil && exact {
			upload = committed
		} else {
			// Delete only after a successful fact lookup proves this candidate
			// key was not committed. An unknown PostgreSQL outcome must preserve
			// bytes that a durable chunk row may reference.
			if lookupErr == nil {
				_ = s.blobs.Delete(ctx, key)
			}
			return ResumableUpload{}, normalizeError(err)
		}
	}
	if upload.Offset == upload.Length {
		if _, err := s.finishResumable(ctx, claims, upload); err != nil {
			return ResumableUpload{}, err
		}
		upload.Completed = true
	}
	return upload, nil
}

func (s *Service) acquireTUSUpload(ctx context.Context) error {
	if s.tusUploadSlots == nil {
		return nil
	}
	select {
	case s.tusUploadSlots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) releaseTUSUpload() {
	if s.tusUploadSlots != nil {
		<-s.tusUploadSlots
	}
}

func (s *Service) findResumableChunkCommit(ctx context.Context, claims auth.Claims, id string, offset, size int64, key string) (ResumableUpload, bool, error) {
	var upload ResumableUpload
	var exact bool
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		if err := scanResumable(tx.QueryRow(ctx, `
			select id::text,bucket_id,object_name,upload_length,upload_offset,content_type,cache_control,upsert,version,completed_at is not null,terminating_at is not null,coalesce(owner_id,''),user_metadata,expires_at
			from storage.tus_uploads where id=$1`, id), &upload); err != nil {
			return err
		}
		if !internalUploadOwnerAllowed(claims, upload.OwnerID) || upload.Terminating {
			return ErrNotFound
		}
		return tx.QueryRow(ctx, `
			select exists(
			  select 1 from storage.tus_upload_chunks
			  where upload_id=$1 and chunk_offset=$2 and size=$3 and object_key=$4
			)`, id, offset, size, key).Scan(&exact)
	})
	if errors.Is(normalizeError(err), ErrNotFound) {
		return ResumableUpload{}, false, nil
	}
	if err != nil {
		return ResumableUpload{}, false, normalizeError(err)
	}
	exact = exact && upload.Offset >= offset+size
	return upload, exact, nil
}

func (s *Service) finishResumable(ctx context.Context, claims auth.Claims, upload ResumableUpload) (Object, error) {
	if existing, ok, err := s.findResumableObject(ctx, claims, upload); err != nil {
		return Object{}, err
	} else if ok {
		if err := s.cleanupCompletedResumable(ctx, claims, upload); err != nil {
			return Object{}, err
		}
		return existing, nil
	}
	legacy, chunks, err := s.resumableContent(ctx, claims, upload)
	if err != nil {
		return Object{}, err
	}
	reader := &resumableContentReader{ctx: ctx, store: s.blobs, legacy: bytes.NewReader(legacy), chunks: chunks}
	defer reader.Close()
	object, err := s.uploadWithVersion(ctx, claims, upload.Bucket, upload.Name, reader, upload.Length, upload.ContentType, upload.CacheControl, upload.Upsert, upload.UserMetadata, nil, upload.Version, "resumable", false, "")
	if err != nil {
		// Concurrent finalizers and lost DB acknowledgements converge on the
		// preallocated TUS version. Never adopt a different object version.
		if existing, ok, findErr := s.findResumableObject(ctx, claims, upload); findErr == nil && ok {
			object = existing
		} else {
			return Object{}, err
		}
	}
	// The final object is already durable. Staging cleanup is idempotent and
	// deliberately best-effort so a transient delete error cannot turn a
	// successful upload into an unsafe client retry.
	if err := s.cleanupCompletedResumable(ctx, claims, upload); err != nil {
		return Object{}, err
	}
	return object, nil
}

func (s *Service) findResumableObject(ctx context.Context, claims auth.Claims, upload ResumableUpload) (Object, bool, error) {
	object, found, err := s.findObjectSuper(ctx, upload.Bucket, upload.Name)
	if err != nil {
		return Object{}, false, err
	}
	return object, found && object.Version == upload.Version, nil
}

func (s *Service) cleanupCompletedResumable(ctx context.Context, claims auth.Claims, upload ResumableUpload) error {
	keys := []string{}
	allQueued := true
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var current ResumableUpload
		if err := scanResumable(tx.QueryRow(ctx, `
			select id::text,bucket_id,object_name,upload_length,upload_offset,content_type,cache_control,upsert,version,completed_at is not null,terminating_at is not null,coalesce(owner_id,''),user_metadata,expires_at
			from storage.tus_uploads where id=$1 for update`, upload.ID), &current); err != nil {
			return err
		}
		if current.Version != upload.Version || !internalUploadOwnerAllowed(claims, current.OwnerID) || current.Terminating {
			return ErrNotFound
		}
		rows, err := tx.Query(ctx, "select object_key from storage.tus_upload_chunks where upload_id=$1", upload.ID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				return err
			}
			keys = append(keys, key)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, key := range keys {
			queued, err := s.enqueueBlobDeleteTx(ctx, tx, key)
			if err != nil {
				return err
			}
			allQueued = allQueued && queued
		}
		if len(keys) == 0 || allQueued {
			if _, err := tx.Exec(ctx, "delete from storage.tus_upload_chunks where upload_id=$1", upload.ID); err != nil {
				return err
			}
			_, err = tx.Exec(ctx, "update storage.tus_uploads set content=''::bytea,completed_at=coalesce(completed_at,now()) where id=$1 and version=$2", upload.ID, upload.Version)
			return err
		}
		return nil
	})
	if err != nil {
		return normalizeError(err)
	}
	if len(keys) == 0 || allQueued {
		return nil
	}
	postCommitQueued, queueErr := s.enqueueBlobDeletes(ctx, keys)
	if queueErr != nil {
		return fmt.Errorf("resumable upload was committed but staging cleanup enqueue failed: %w", queueErr)
	}
	if !postCommitQueued {
		for _, key := range keys {
			if err := s.blobs.Delete(ctx, key); err != nil {
				return fmt.Errorf("delete completed resumable chunk: %w", err)
			}
		}
	}
	return normalizeError(s.db.Super(ctx, func(tx pgx.Tx) error {
		var currentVersion string
		if err := tx.QueryRow(ctx, "select version from storage.tus_uploads where id=$1 for update", upload.ID).Scan(&currentVersion); err != nil {
			return err
		}
		if currentVersion != upload.Version {
			return ErrNotFound
		}
		if _, err := tx.Exec(ctx, "delete from storage.tus_upload_chunks where upload_id=$1", upload.ID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, "update storage.tus_uploads set content=''::bytea,completed_at=coalesce(completed_at,now()) where id=$1 and version=$2", upload.ID, upload.Version)
		return err
	}))
}

func (s *Service) resumableContent(ctx context.Context, claims auth.Claims, upload ResumableUpload) ([]byte, []resumableChunk, error) {
	var legacy []byte
	chunks := []resumableChunk{}
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var offset int64
		if err := tx.QueryRow(ctx, "select content,upload_offset from storage.tus_uploads where id=$1", upload.ID).Scan(&legacy, &offset); err != nil {
			return err
		}
		if offset != upload.Length {
			return ErrOffset
		}
		rows, err := tx.Query(ctx, `
			select chunk_offset,size,object_key from storage.tus_upload_chunks
			where upload_id=$1 order by chunk_offset`, upload.ID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var chunk resumableChunk
			if err := rows.Scan(&chunk.Offset, &chunk.Size, &chunk.Key); err != nil {
				return err
			}
			chunks = append(chunks, chunk)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, nil, normalizeError(err)
	}
	expected := int64(len(legacy))
	for _, chunk := range chunks {
		if chunk.Offset != expected || chunk.Size < 0 {
			return nil, nil, fmt.Errorf("resumable upload has non-contiguous chunks")
		}
		expected += chunk.Size
	}
	if expected != upload.Length {
		return nil, nil, fmt.Errorf("resumable upload content length mismatch")
	}
	return legacy, chunks, nil
}

func (s *Service) DeleteResumable(ctx context.Context, claims auth.Claims, id string) error {
	keys := []string{}
	allQueued := true
	var version string
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		var upload ResumableUpload
		if err := scanResumable(tx.QueryRow(ctx, `
			select id::text,bucket_id,object_name,upload_length,upload_offset,content_type,cache_control,upsert,version,completed_at is not null,terminating_at is not null,coalesce(owner_id,''),user_metadata,expires_at
			from storage.tus_uploads where id=$1 for update`, id), &upload); err != nil {
			return err
		}
		if !internalUploadOwnerAllowed(claims, upload.OwnerID) {
			return ErrNotFound
		}
		version = upload.Version
		if _, err := tx.Exec(ctx, "update storage.tus_uploads set terminating_at=coalesce(terminating_at,now()) where id=$1", id); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, "select object_key from storage.tus_upload_chunks where upload_id=$1", id)
		if err != nil {
			return err
		}
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				return err
			}
			keys = append(keys, key)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()
		for _, key := range keys {
			queued, err := s.enqueueBlobDeleteTx(ctx, tx, key)
			if err != nil {
				return err
			}
			allQueued = allQueued && queued
		}
		if len(keys) == 0 || allQueued {
			command, err := tx.Exec(ctx, "delete from storage.tus_uploads where id=$1 and version=$2", id, version)
			if err != nil {
				return err
			}
			if command.RowsAffected() == 0 {
				return ErrNotFound
			}
		}
		return nil
	})
	if err != nil {
		return normalizeError(err)
	}
	if len(keys) == 0 || allQueued {
		return nil
	}
	postCommitQueued, queueErr := s.enqueueBlobDeletes(ctx, keys)
	if queueErr != nil {
		return fmt.Errorf("resumable termination was committed but staging cleanup enqueue failed: %w", queueErr)
	}
	if !postCommitQueued {
		for _, key := range keys {
			if err := s.blobs.Delete(ctx, key); err != nil {
				return fmt.Errorf("delete resumable chunk: %w", err)
			}
		}
	}
	return normalizeError(s.db.Super(ctx, func(tx pgx.Tx) error {
		command, err := tx.Exec(ctx, "delete from storage.tus_uploads where id=$1 and version=$2 and terminating_at is not null", id, version)
		if err != nil {
			return err
		}
		if command.RowsAffected() == 0 {
			return ErrNotFound
		}
		return nil
	}))
}

type expiredResumableCleanup struct {
	id      string
	version string
	keys    []string
}

// CleanupExpiredResumables removes uploads whose fixed creation deadline has
// elapsed, including completed rows retained for terminal PATCH retries. When
// the durable blob-delete outbox is enabled, row removal and cleanup jobs
// commit atomically. Queue-disabled deployments delete staging blobs first and
// retain the terminating row after any unknown provider outcome so the next
// sweep can safely retry.
func (s *Service) CleanupExpiredResumables(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		limit = 1
	}
	direct := make([]expiredResumableCleanup, 0)
	removed := 0
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			select id::text,version
			from storage.tus_uploads
			where expires_at <= clock_timestamp()
			order by expires_at,id
			for update skip locked limit $1`, limit)
		if err != nil {
			return err
		}
		items := make([]expiredResumableCleanup, 0, limit)
		for rows.Next() {
			var item expiredResumableCleanup
			if err := rows.Scan(&item.id, &item.version); err != nil {
				rows.Close()
				return err
			}
			items = append(items, item)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		for index := range items {
			item := &items[index]
			chunkRows, err := tx.Query(ctx, `select object_key from storage.tus_upload_chunks where upload_id=$1 order by chunk_offset`, item.id)
			if err != nil {
				return err
			}
			for chunkRows.Next() {
				var key string
				if err := chunkRows.Scan(&key); err != nil {
					chunkRows.Close()
					return err
				}
				item.keys = append(item.keys, key)
			}
			if err := chunkRows.Err(); err != nil {
				chunkRows.Close()
				return err
			}
			chunkRows.Close()
			if _, err := tx.Exec(ctx, `update storage.tus_uploads set terminating_at=coalesce(terminating_at,clock_timestamp()) where id=$1 and version=$2`, item.id, item.version); err != nil {
				return err
			}
			allQueued := true
			for _, key := range item.keys {
				queued, err := s.enqueueBlobDeleteTx(ctx, tx, key)
				if err != nil {
					return err
				}
				allQueued = allQueued && queued
			}
			if len(item.keys) == 0 || allQueued {
				command, err := tx.Exec(ctx, `delete from storage.tus_uploads
					where id=$1 and version=$2 and expires_at <= clock_timestamp()`, item.id, item.version)
				if err != nil {
					return err
				}
				removed += int(command.RowsAffected())
				continue
			}
			direct = append(direct, *item)
		}
		return nil
	})
	if err != nil {
		return removed, normalizeError(err)
	}
	for _, item := range direct {
		postCommitQueued, queueErr := s.enqueueBlobDeletes(ctx, item.keys)
		if queueErr != nil {
			return removed, fmt.Errorf("expired resumable was marked terminating but staging cleanup enqueue failed: %w", queueErr)
		}
		if !postCommitQueued {
			if s.blobs == nil {
				return removed, errors.New("resumable cleanup requires a blob backend")
			}
			for _, key := range item.keys {
				if err := s.blobs.Delete(ctx, key); err != nil {
					return removed, fmt.Errorf("delete expired resumable chunk: %w", err)
				}
			}
		}
		err := s.db.Super(ctx, func(tx pgx.Tx) error {
			command, err := tx.Exec(ctx, `delete from storage.tus_uploads
				where id=$1 and version=$2 and terminating_at is not null
				  and expires_at <= clock_timestamp()`, item.id, item.version)
			if err == nil {
				removed += int(command.RowsAffected())
			}
			return err
		})
		if err != nil {
			return removed, normalizeError(err)
		}
	}
	return removed, nil
}

func scanResumable(row rowScanner, upload *ResumableUpload) error {
	var userMetadata []byte
	if err := row.Scan(&upload.ID, &upload.Bucket, &upload.Name, &upload.Length, &upload.Offset, &upload.ContentType, &upload.CacheControl, &upload.Upsert, &upload.Version, &upload.Completed, &upload.Terminating, &upload.OwnerID, &userMetadata, &upload.ExpiresAt); err != nil {
		return err
	}
	upload.UserMetadata = nil
	if len(userMetadata) > 0 && string(userMetadata) != "null" {
		if err := json.Unmarshal(userMetadata, &upload.UserMetadata); err != nil {
			return fmt.Errorf("decode resumable user metadata: %w", err)
		}
	}
	return nil
}

func (s *Service) tusStagingKey(uploadID string, offset int64, chunkID string) string {
	return fmt.Sprintf("%s/__tus/%s/%020d/%s", s.tenantID, uploadID, offset, chunkID)
}

type resumableContentReader struct {
	ctx   context.Context
	store interface {
		Get(context.Context, string) (io.ReadCloser, minio.ObjectInfo, error)
	}
	legacy *bytes.Reader
	chunks []resumableChunk
	index  int
	body   io.ReadCloser
	read   int64
}

func (r *resumableContentReader) Read(p []byte) (int, error) {
	for {
		if r.legacy != nil {
			n, err := r.legacy.Read(p)
			if err != io.EOF {
				return n, err
			}
			r.legacy = nil
			if n > 0 {
				return n, nil
			}
		}
		if r.body == nil {
			if r.index >= len(r.chunks) {
				return 0, io.EOF
			}
			chunk := r.chunks[r.index]
			body, info, err := r.store.Get(r.ctx, chunk.Key)
			if err != nil {
				return 0, err
			}
			if info.Size != chunk.Size {
				_ = body.Close()
				return 0, fmt.Errorf("resumable chunk size mismatch")
			}
			r.body = body
			r.read = 0
		}
		n, err := r.body.Read(p)
		r.read += int64(n)
		if err == io.EOF {
			expected := r.chunks[r.index].Size
			_ = r.body.Close()
			r.body = nil
			r.index++
			if r.read != expected {
				return n, fmt.Errorf("resumable chunk length changed")
			}
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (r *resumableContentReader) Close() error {
	if r.body == nil {
		return nil
	}
	err := r.body.Close()
	r.body = nil
	return err
}

// SizedBody wraps a request body whose length the client declared (Content-Length), so that
// the storage layer can hand the exact size to the object store instead of streaming with an
// unknown length. size must be the number of bytes the reader yields.
func SizedBody(r io.Reader, size int64) io.Reader {
	if size < 0 {
		return r
	}
	return &sizedReader{Reader: r, size: size}
}

type sizedReader struct {
	io.Reader
	size int64
}

// KnownSize reports the declared length of the body.
func (r *sizedReader) KnownSize() int64 { return r.size }
