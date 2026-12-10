package storage

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/zhangjunzhao/go-storage/internal/auth"
)

// MaxObjectsPerDeleteBatch matches native Storage's object batch size. Each
// version can expand to the object key and its optional .info sidecar, keeping
// one backend delete batch within the native 1,000-key ceiling.
const MaxObjectsPerDeleteBatch = 500

// TransactionalBulkDeleteSink atomically persists physical cleanup and
// ObjectRemoved:Delete lifecycle work in the metadata transaction. A false
// result selects the explicit post-commit path (for example, an external
// pg-boss database that cannot share the metadata transaction).
type TransactionalBulkDeleteSink interface {
	EnqueueBulkDeleteTx(context.Context, pgx.Tx, string, []Object) (bool, error)
}

// BulkDeleteSink persists one already-committed metadata batch. Implementors
// must enqueue the entire slice atomically: returning an error after only part
// of the slice was queued would make recovery ambiguous.
type BulkDeleteSink interface {
	EnqueueBulkDelete(context.Context, string, []Object) (bool, error)
}

// BulkDeleteLifecycleRequirement lets a combined sink report that lifecycle
// delivery is disabled. It keeps committed-boundary recovery data precise
// when an external queue is used only for physical cleanup.
type BulkDeleteLifecycleRequirement interface {
	BulkDeleteLifecycleEnabled() bool
}

// BulkDeleteCommittedError marks a cross-system commit boundary. Every object
// in Committed has already been removed from PostgreSQL metadata and must not
// be presented as live even though later work failed. PendingCleanup and
// PendingLifecycle record the work observed as unfinished by this process.
// NextInputIndex and UnprocessedNames distinguish later request items whose
// metadata transaction was never attempted. This state is returned to the
// caller; it is not a durable coordinator across the external-database crash
// window or an indeterminate queue COMMIT acknowledgement.
type BulkDeleteCommittedError struct {
	Committed        []Object
	PendingCleanup   []Object
	PendingLifecycle []Object
	NextInputIndex   int
	UnprocessedNames []string
	Stage            string
	Err              error
}

// DeleteObjectEntry is either an unpinned name (VersionID nil) or an exact
// current-version selection. Native Storage accepts both shapes in the REST
// bulk-delete body even though its versioning schema currently retains only
// one live row per bucket/name.
type DeleteObjectEntry struct {
	Name      string
	VersionID *string
}

func (e *BulkDeleteCommittedError) Error() string {
	if e == nil {
		return "bulk delete metadata was committed"
	}
	return fmt.Sprintf(
		"bulk delete metadata was committed for %d object(s), but %s failed (pending cleanup=%d, pending lifecycle=%d, next input=%d, unprocessed=%d): %v",
		len(e.Committed), e.Stage, len(e.PendingCleanup), len(e.PendingLifecycle), e.NextInputIndex, len(e.UnprocessedNames), e.Err,
	)
}

func (e *BulkDeleteCommittedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// DeleteObjects removes object metadata in native-compatible 500-object
// transactions and returns only rows actually deleted. Missing names and rows
// hidden by RLS are skipped. All names are validated before the first commit,
// preventing invalid input in a later batch from causing a partial mutation.
//
// Remote blob I/O never runs inside a metadata transaction. Same-database
// queues provide a transactional outbox. External queues atomically enqueue
// each committed batch afterward; queue-disabled deployments synchronously
// clean blobs and emit lifecycle events after commit. Any failure after a
// commit is surfaced as BulkDeleteCommittedError with the process-observed
// pending and unprocessed state.
func (s *Service) DeleteObjects(ctx context.Context, claims auth.Claims, bucket string, names []string) ([]Object, error) {
	entries := make([]DeleteObjectEntry, 0, len(names))
	for _, name := range names {
		entries = append(entries, DeleteObjectEntry{Name: name})
	}
	return s.DeleteObjectEntries(ctx, claims, bucket, entries)
}

// DeleteObjectEntries implements the native mixed string/{path,versionId}
// bulk-delete contract. A mismatched pinned version is treated like a missing
// row and is not returned or deleted.
func (s *Service) DeleteObjectEntries(ctx context.Context, claims auth.Claims, bucket string, entries []DeleteObjectEntry) ([]Object, error) {
	for _, entry := range entries {
		if err := ValidateObjectName(entry.Name); err != nil {
			return nil, err
		}
	}
	if len(entries) == 0 {
		return []Object{}, nil
	}

	committed := make([]Object, 0, len(entries))
	for start := 0; start < len(entries); start += MaxObjectsPerDeleteBatch {
		end := min(start+MaxObjectsPerDeleteBatch, len(entries))
		requested := entries[start:end]
		plainNames := make([]string, 0, len(requested))
		versionedNames := make([]string, 0, len(requested))
		versionIDs := make([]string, 0, len(requested))
		for _, entry := range requested {
			if entry.VersionID == nil {
				plainNames = append(plainNames, entry.Name)
			} else {
				versionedNames = append(versionedNames, entry.Name)
				versionIDs = append(versionIDs, *entry.VersionID)
			}
		}
		var deleted []Object
		outboxQueued := false

		err := s.db.WithScope(ctx, claims, s.tenantID, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `
				delete from storage.objects
				where bucket_id=$1 and (
				  name=any($2::text[])
				  or (name,version) in (select * from unnest($3::text[],$4::text[]))
				)
				returning id::text,bucket_id,name,metadata,user_metadata,version,created_at,updated_at`,
				bucket, plainNames, versionedNames, versionIDs)
			if err != nil {
				return err
			}
			for rows.Next() {
				object, err := scanBulkDeleteObject(rows)
				if err != nil {
					rows.Close()
					return err
				}
				deleted = append(deleted, object)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}

			deleted = orderBulkDeleteEntryResults(requested, deleted)
			if len(deleted) == 0 {
				return nil
			}
			// Caller-scoped DELETE authorization has completed. Queue tables are
			// intentionally inaccessible to anon/authenticated roles.
			if err := resetRoleForInternalWork(ctx, tx); err != nil {
				return err
			}
			outboxQueued, err = s.enqueueBulkDeleteTx(ctx, tx, deleted)
			return err
		})
		if err != nil && len(deleted) > 0 {
			batchCommitted, known, lookupErr := s.bulkDeleteBatchCommitOutcome(ctx, deleted)
			if lookupErr != nil || !known {
				outcomeErr := fmt.Errorf("bulk delete metadata transaction outcome is unknown; no post-commit work was attempted: %w", err)
				if lookupErr != nil {
					outcomeErr = fmt.Errorf("%w (fact lookup failed: %v)", outcomeErr, lookupErr)
				}
				if len(committed) == 0 {
					return nil, outcomeErr
				}
				return committed, newBulkDeleteCommittedError(committed, nil, nil, start, deleteEntryNames(entries[start:]), "metadata transaction outcome", outcomeErr)
			}
			if batchCommitted {
				// COMMIT succeeded but its acknowledgement was lost. The same-DB
				// outbox (when selected) committed with the deleted rows; external
				// and queue-disabled modes continue through their post-commit path.
				err = nil
			}
		}
		if err != nil {
			err = normalizeError(err)
			if len(committed) == 0 {
				return nil, err
			}
			return committed, newBulkDeleteCommittedError(committed, nil, nil, start, deleteEntryNames(entries[start:]), "metadata transaction", err)
		}
		if len(deleted) == 0 {
			continue
		}
		committed = append(committed, deleted...)
		if outboxQueued {
			continue
		}

		queued, err := s.enqueueBulkDelete(ctx, deleted)
		if err != nil {
			return committed, newBulkDeleteCommittedError(committed, deleted, s.bulkDeletePendingLifecycle(deleted), end, deleteEntryNames(entries[end:]), "external queue enqueue", err)
		}
		if queued {
			continue
		}

		// Queueing is disabled or no bulk sink is configured. Blob cleanup is
		// necessarily post-commit; keep precise pending slices if it fails.
		for index, object := range deleted {
			key := s.Key(object.BucketID, object.Name, object.Version)
			if err := s.blobs.Delete(ctx, key); err != nil {
				return committed, newBulkDeleteCommittedError(committed, deleted[index:], s.bulkDeletePendingLifecycle(deleted), end, deleteEntryNames(entries[end:]), "blob cleanup", err)
			}
			if object.Version != "" {
				if err := s.blobs.Delete(ctx, key+".info"); err != nil {
					return committed, newBulkDeleteCommittedError(committed, deleted[index:], s.bulkDeletePendingLifecycle(deleted), end, deleteEntryNames(entries[end:]), "blob sidecar cleanup", err)
				}
			}
		}
		for index, object := range deleted {
			event := bulkDeleteLifecycleEvent(object)
			if err := s.emitLifecycle(ctx, event); err != nil {
				return committed, newBulkDeleteCommittedError(committed, nil, deleted[index:], end, deleteEntryNames(entries[end:]), "lifecycle delivery", err)
			}
		}
	}
	return committed, nil
}

func (s *Service) enqueueBulkDeleteTx(ctx context.Context, tx pgx.Tx, objects []Object) (bool, error) {
	sink, ok := s.events.(TransactionalBulkDeleteSink)
	if !ok {
		return false, nil
	}
	return sink.EnqueueBulkDeleteTx(ctx, tx, s.tenantID, objects)
}

func (s *Service) enqueueBulkDelete(ctx context.Context, objects []Object) (bool, error) {
	sink, ok := s.events.(BulkDeleteSink)
	if !ok {
		return false, nil
	}
	return sink.EnqueueBulkDelete(ctx, s.tenantID, objects)
}

func (s *Service) bulkDeletePendingLifecycle(objects []Object) []Object {
	if s.events == nil {
		return nil
	}
	if requirement, ok := s.events.(BulkDeleteLifecycleRequirement); ok && !requirement.BulkDeleteLifecycleEnabled() {
		return nil
	}
	return objects
}

func bulkDeleteLifecycleEvent(object Object) LifecycleEvent {
	return LifecycleEvent{
		Type:     "ObjectRemoved:Delete",
		BucketID: object.BucketID,
		Name:     object.Name,
		Version:  object.Version,
		Metadata: object.Metadata,
	}
}

func orderBulkDeleteResults(requested []string, deleted []Object) []Object {
	entries := make([]DeleteObjectEntry, 0, len(requested))
	for _, name := range requested {
		entries = append(entries, DeleteObjectEntry{Name: name})
	}
	return orderBulkDeleteEntryResults(entries, deleted)
}

func orderBulkDeleteEntryResults(requested []DeleteObjectEntry, deleted []Object) []Object {
	byName := make(map[string]Object, len(deleted))
	for _, object := range deleted {
		byName[object.Name] = object
	}
	ordered := make([]Object, 0, len(deleted))
	for _, entry := range requested {
		if object, ok := byName[entry.Name]; ok {
			ordered = append(ordered, object)
			delete(byName, entry.Name) // duplicate input names return one deleted row
		}
	}
	return ordered
}

func deleteEntryNames(entries []DeleteObjectEntry) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name)
	}
	return names
}

func scanBulkDeleteObject(row rowScanner) (Object, error) {
	var object Object
	var metadata, userMetadata []byte
	var version pgtype.Text
	var createdAt, updatedAt pgtype.Timestamptz
	if err := row.Scan(
		&object.ID, &object.BucketID, &object.Name, &metadata, &userMetadata,
		&version, &createdAt, &updatedAt,
	); err != nil {
		return Object{}, normalizeError(err)
	}
	if len(metadata) > 0 && string(metadata) != "null" {
		if err := json.Unmarshal(metadata, &object.Metadata); err != nil {
			return Object{}, err
		}
	}
	if len(userMetadata) > 0 && string(userMetadata) != "null" {
		if err := json.Unmarshal(userMetadata, &object.UserMetadata); err != nil {
			return Object{}, err
		}
	} else {
		object.UserMetadata = map[string]any{}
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
	return object, nil
}

// bulkDeleteBatchCommitOutcome fact-checks an errored metadata COMMIT. An
// atomic transaction is known committed when none of the exact deleted
// versions remain, and known rolled back when all remain. A mixed result is
// deliberately reported unknown rather than risking cleanup of live bytes.
func (s *Service) bulkDeleteBatchCommitOutcome(ctx context.Context, objects []Object) (committed, known bool, err error) {
	remaining := 0
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		for _, object := range objects {
			var exists bool
			if err := tx.QueryRow(ctx, `
				select exists(
				  select 1 from storage.objects
				  where bucket_id=$1 and name=$2
				    and (version=$3 or ($3='' and version is null))
				)`, object.BucketID, object.Name, object.Version).Scan(&exists); err != nil {
				return err
			}
			if exists {
				remaining++
			}
		}
		return nil
	})
	if err != nil {
		return false, false, err
	}
	switch remaining {
	case 0:
		return true, true, nil
	case len(objects):
		return false, true, nil
	default:
		return false, false, nil
	}
}

func newBulkDeleteCommittedError(committed, pendingCleanup, pendingLifecycle []Object, nextInputIndex int, unprocessedNames []string, stage string, err error) *BulkDeleteCommittedError {
	return &BulkDeleteCommittedError{
		Committed:        append([]Object(nil), committed...),
		PendingCleanup:   append([]Object(nil), pendingCleanup...),
		PendingLifecycle: append([]Object(nil), pendingLifecycle...),
		NextInputIndex:   nextInputIndex,
		UnprocessedNames: append([]string(nil), unprocessedNames...),
		Stage:            stage,
		Err:              err,
	}
}
