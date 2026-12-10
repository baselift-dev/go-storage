package vector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const s3VectorShardCapacity = 10_000

type s3Reservation struct {
	ID             string
	ShardID        int64
	SlotNo         int
	ShardKey       string
	Status         string
	LeaseExpiresAt time.Time
}

type s3Placement struct {
	Bucket      string
	Index       string
	Reservation *s3Reservation
}

func (s *Service) checkS3Configuration() error {
	if s == nil {
		return fmt.Errorf("%w: Vector service is not configured", ErrBackendUnavailable)
	}
	if s.s3InitErr != nil {
		return fmt.Errorf("%w: %v", ErrBackendUnavailable, s.s3InitErr)
	}
	if s.s3Store == nil || len(s.normalizedS3Buckets()) == 0 {
		return fmt.Errorf("%w: VECTOR_BUCKET_PROVIDER=s3 requires VECTOR_S3_BUCKETS", ErrBackendUnavailable)
	}
	if s.multiTenant && s.coordinationDB == nil {
		return fmt.Errorf("%w: multitenant S3 Vectors requires the shard coordination database", ErrBackendUnavailable)
	}
	return nil
}

func (s *Service) normalizedS3Buckets() []string {
	seen := make(map[string]struct{}, len(s.s3Buckets))
	buckets := make([]string, 0, len(s.s3Buckets))
	for _, value := range s.s3Buckets {
		bucket := strings.TrimSpace(value)
		if bucket == "" {
			continue
		}
		if _, exists := seen[bucket]; exists {
			continue
		}
		seen[bucket] = struct{}{}
		buckets = append(buckets, bucket)
	}
	return buckets
}

func s3CoordinationError(message string, cause error) error {
	return &S3ProviderError{
		StatusCode: 500,
		Code:       "InternalError",
		Message:    message,
		Cause:      cause,
	}
}

func s3NoAvailableShard(cause error) error {
	return &S3ProviderError{
		StatusCode: 500,
		Code:       "NoAvailableShard",
		Message:    "No available shards are available to host the resource. Please try again later.",
		Cause:      cause,
	}
}

func (s *Service) ensureS3Shards(ctx context.Context) error {
	if err := s.checkS3Configuration(); err != nil {
		return err
	}
	if !s.multiTenant {
		return nil
	}
	err := s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-s3-shards',0))`); err != nil {
			return err
		}
		return s.ensureS3ShardsTx(ctx, tx)
	})
	if err != nil {
		return s3CoordinationError("S3 Vectors shard coordination is unavailable", err)
	}
	return nil
}

func (s *Service) ensureS3ShardsTx(ctx context.Context, tx pgx.Tx) error {
	for _, shardKey := range s.normalizedS3Buckets() {
		if _, err := tx.Exec(ctx, `
insert into public.shard(kind,shard_key,capacity,status,next_slot)
values($1,$2,$3,'active',0)
on conflict(kind,shard_key) do nothing`, vectorResourceKind, shardKey, s3VectorShardCapacity); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) reserveS3Placement(ctx context.Context, bucket, index string) (s3Placement, error) {
	physicalBucket, physicalIndex, err := s.s3Target(index)
	if err != nil {
		return s3Placement{}, err
	}
	if !s.multiTenant {
		return s3Placement{Bucket: physicalBucket, Index: physicalIndex}, nil
	}
	var placement s3Placement
	err = s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		var reserveErr error
		placement, reserveErr = s.reserveS3PlacementTx(ctx, tx, bucket, index, physicalIndex)
		return reserveErr
	})
	if err != nil {
		var provider *S3ProviderError
		if errors.As(err, &provider) {
			return s3Placement{}, err
		}
		return s3Placement{}, s3CoordinationError("S3 Vectors shard reservation failed", err)
	}
	return placement, nil
}

func (s *Service) reserveS3PlacementTx(ctx context.Context, tx pgx.Tx, bucket, index, physicalIndex string) (s3Placement, error) {
	resourceID := vectorResourceID(bucket, index)
	configuredBuckets := s.normalizedS3Buckets()
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-s3-shards',0))`); err != nil {
		return s3Placement{}, err
	}
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, resourceID); err != nil {
		return s3Placement{}, err
	}
	if err := s.ensureS3ShardsTx(ctx, tx); err != nil {
		return s3Placement{}, err
	}

	var reservation s3Reservation
	var leaseValid bool
	err := tx.QueryRow(ctx, `
select r.id::text,r.shard_id,r.slot_no,s.shard_key,r.status,r.lease_expires_at,
       r.lease_expires_at>now()
from public.shard_reservation r
join public.shard s on s.id=r.shard_id and s.kind=$2
where r.tenant_id=$1 and r.kind=$2 and r.resource_id=$3
limit 1 for update`, s.tenantID, vectorResourceKind, resourceID).Scan(
		&reservation.ID, &reservation.ShardID, &reservation.SlotNo, &reservation.ShardKey,
		&reservation.Status, &reservation.LeaseExpiresAt, &leaseValid,
	)
	if err == nil {
		if reservation.Status == "confirmed" || (reservation.Status == "pending" && leaseValid) {
			return s3Placement{Bucket: reservation.ShardKey, Index: physicalIndex, Reservation: &reservation}, nil
		}
		if _, err := tx.Exec(ctx, `delete from public.shard_reservation where id=$1`, reservation.ID); err != nil {
			return s3Placement{}, err
		}
		if _, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=null,resource_id=null
where shard_id=$1 and slot_no=$2 and (resource_id is null or resource_id=$3)`,
			reservation.ShardID, reservation.SlotNo, resourceID); err != nil {
			return s3Placement{}, err
		}
		reservation = s3Reservation{}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return s3Placement{}, err
	}

	var shardID int64
	var shardKey string
	err = tx.QueryRow(ctx, `
with candidates as (
  select s.id,s.shard_key,s.capacity,s.next_slot,
         greatest((s.capacity-s.next_slot)+coalesce((
           select count(*) from public.shard_slots sl
           where sl.shard_id=s.id and sl.resource_id is null
             and not exists (
               select 1 from public.shard_reservation sr
               where sr.shard_id=sl.shard_id and sr.slot_no=sl.slot_no
                 and (sr.status='confirmed' or (sr.status='pending' and sr.lease_expires_at>now()))
             )
         ),0),0) as free_capacity
  from public.shard s
  where s.kind=$1 and s.status='active' and s.shard_key=any($2::text[])
  for update
)
select id,shard_key from candidates
where free_capacity>0
order by free_capacity asc,shard_key asc
limit 1`, vectorResourceKind, configuredBuckets).Scan(&shardID, &shardKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return s3Placement{}, s3NoAvailableShard(nil)
	}
	if err != nil {
		return s3Placement{}, err
	}

	var slotNo int
	err = tx.QueryRow(ctx, `
with pick as (
  select sl.slot_no from public.shard_slots sl
  where sl.shard_id=$1 and sl.resource_id is null
    and not exists (
      select 1 from public.shard_reservation sr
      where sr.shard_id=sl.shard_id and sr.slot_no=sl.slot_no
        and (sr.status='confirmed' or (sr.status='pending' and sr.lease_expires_at>now()))
    )
  order by sl.slot_no limit 1 for update skip locked
)
update public.shard_slots sl set tenant_id=$2
from pick where sl.shard_id=$1 and sl.slot_no=pick.slot_no
returning sl.slot_no`, shardID, s.tenantID).Scan(&slotNo)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `
update public.shard set next_slot=next_slot+1
where id=$1 and status='active' and next_slot<capacity
returning next_slot-1`, shardID).Scan(&slotNo)
		if errors.Is(err, pgx.ErrNoRows) {
			return s3Placement{}, s3NoAvailableShard(nil)
		}
		if err != nil {
			return s3Placement{}, err
		}
		if _, err := tx.Exec(ctx, `insert into public.shard_slots(shard_id,slot_no,tenant_id) values($1,$2,$3)`, shardID, slotNo, s.tenantID); err != nil {
			return s3Placement{}, err
		}
	} else if err != nil {
		return s3Placement{}, err
	}

	if _, err := tx.Exec(ctx, `
delete from public.shard_reservation
where shard_id=$1 and slot_no=$2
  and (status in ('cancelled','expired') or (status='pending' and lease_expires_at<=now()))`, shardID, slotNo); err != nil {
		return s3Placement{}, err
	}
	reservation = s3Reservation{
		ID:       uuid.NewString(),
		ShardID:  shardID,
		SlotNo:   slotNo,
		ShardKey: shardKey,
		Status:   "pending",
	}
	err = tx.QueryRow(ctx, `
insert into public.shard_reservation(
  id,kind,tenant_id,resource_id,shard_id,slot_no,status,lease_expires_at
) values($1,$2,$3,$4,$5,$6,'pending',now()+($7::bigint*interval '1 millisecond'))
returning lease_expires_at`, reservation.ID, vectorResourceKind, s.tenantID, resourceID,
		reservation.ShardID, reservation.SlotNo, vectorLease.Milliseconds()).Scan(&reservation.LeaseExpiresAt)
	if err != nil {
		return s3Placement{}, err
	}
	return s3Placement{
		Bucket:      reservation.ShardKey,
		Index:       physicalIndex,
		Reservation: &reservation,
	}, nil
}

func (s *Service) confirmS3Placement(ctx context.Context, bucket, index string, placement s3Placement) error {
	if !s.multiTenant || placement.Reservation == nil {
		return nil
	}
	err := s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		return s.confirmS3PlacementTx(ctx, tx, bucket, index, placement)
	})
	if err != nil {
		return s3CoordinationError("S3 Vectors shard confirmation failed", err)
	}
	return nil
}

func (s *Service) confirmS3PlacementTx(ctx context.Context, tx pgx.Tx, bucket, index string, placement s3Placement) error {
	if !s.multiTenant || placement.Reservation == nil {
		return nil
	}
	resourceID := vectorResourceID(bucket, index)
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-s3-shards',0))`); err != nil {
		return err
	}
	reservation := placement.Reservation
	var status, storedResource string
	var shardID int64
	var slotNo int
	var leaseValid bool
	err := tx.QueryRow(ctx, `
select status,resource_id,shard_id,slot_no,lease_expires_at>now()
from public.shard_reservation
where id=$1 and tenant_id=$2
for update`, reservation.ID, s.tenantID).Scan(&status, &storedResource, &shardID, &slotNo, &leaseValid)
	if errors.Is(err, pgx.ErrNoRows) {
		return errors.New("Vector shard reservation not found")
	}
	if err != nil {
		return err
	}
	if storedResource != resourceID || shardID != reservation.ShardID || slotNo != reservation.SlotNo {
		return errors.New("Vector shard reservation resource does not match")
	}
	if status == "confirmed" {
		return nil
	}
	if status != "pending" {
		return fmt.Errorf("Vector shard reservation has invalid status %q", status)
	}
	if !leaseValid {
		return errors.New("Vector shard reservation lease expired")
	}
	tag, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=$3,resource_id=$4
where shard_id=$1 and slot_no=$2 and (resource_id is null or resource_id=$4)`,
		shardID, slotNo, s.tenantID, resourceID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("Vector shard reservation slot not found")
	}
	tag, err = tx.Exec(ctx, `update public.shard_reservation set status='confirmed' where id=$1 and status='pending'`, reservation.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("Vector shard reservation was not confirmed")
	}
	return nil
}

func (s *Service) resolveS3Placement(ctx context.Context, bucket, index string) (s3Placement, error) {
	physicalBucket, physicalIndex, err := s.s3Target(index)
	if err != nil {
		return s3Placement{}, err
	}
	if !s.multiTenant {
		return s3Placement{Bucket: physicalBucket, Index: physicalIndex}, nil
	}
	var placement s3Placement
	err = s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		var queryErr error
		placement, queryErr = s.resolveS3PlacementTx(ctx, tx, bucket, index, physicalIndex)
		return queryErr
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return s3Placement{}, s3NoAvailableShard(err)
	}
	if err != nil {
		return s3Placement{}, s3CoordinationError("S3 Vectors shard lookup failed", err)
	}
	return placement, nil
}

func (s *Service) resolveS3PlacementTx(ctx context.Context, tx pgx.Tx, bucket, index, physicalIndex string) (s3Placement, error) {
	resourceID := vectorResourceID(bucket, index)
	placement := s3Placement{Index: physicalIndex}
	var reservation s3Reservation
	err := tx.QueryRow(ctx, `
select s.shard_key,s.id,sl.slot_no,r.id::text,r.status,r.lease_expires_at
from public.shard_slots sl
join public.shard s on s.id=sl.shard_id and s.kind=$2
join public.shard_reservation r
  on r.shard_id=sl.shard_id and r.slot_no=sl.slot_no
 and r.tenant_id=sl.tenant_id and r.resource_id=sl.resource_id
 and r.kind=$2 and r.status='confirmed'
where sl.tenant_id=$1 and sl.resource_id=$3
order by s.id,sl.slot_no
limit 1`, s.tenantID, vectorResourceKind, resourceID).Scan(
		&placement.Bucket, &reservation.ShardID, &reservation.SlotNo,
		&reservation.ID, &reservation.Status, &reservation.LeaseExpiresAt,
	)
	if err != nil {
		return s3Placement{}, err
	}
	reservation.ShardKey = placement.Bucket
	placement.Reservation = &reservation
	return placement, nil
}

func (s *Service) releaseS3Placement(ctx context.Context, bucket, index string, placement s3Placement) error {
	if !s.multiTenant || placement.Reservation == nil {
		return nil
	}
	err := s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		return s.releaseS3PlacementTxMode(ctx, tx, bucket, index, placement, false)
	})
	if err != nil {
		return s3CoordinationError("S3 Vectors shard release failed", err)
	}
	return nil
}

func (s *Service) releaseS3PlacementTx(ctx context.Context, tx pgx.Tx, bucket, index string, placement s3Placement) error {
	return s.releaseS3PlacementTxMode(ctx, tx, bucket, index, placement, false)
}

func (s *Service) cancelPendingS3Placement(ctx context.Context, bucket, index string, placement s3Placement) error {
	if !s.multiTenant || placement.Reservation == nil {
		return nil
	}
	err := s.coordinationDB.Super(ctx, func(tx pgx.Tx) error {
		return s.releaseS3PlacementTxMode(ctx, tx, bucket, index, placement, true)
	})
	if err != nil {
		return s3CoordinationError("S3 Vectors pending shard cancellation failed", err)
	}
	return nil
}

func (s *Service) releaseS3PlacementTxMode(ctx context.Context, tx pgx.Tx, bucket, index string, placement s3Placement, pendingOnly bool) error {
	if !s.multiTenant || placement.Reservation == nil {
		return nil
	}
	resourceID := vectorResourceID(bucket, index)
	reservation := placement.Reservation
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended('go-storage:vector-s3-shards',0))`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, resourceID); err != nil {
		return err
	}
	// The reservation UUID is the generation fence. A delayed compensator must
	// never free a newer request's assignment for the same logical name.
	var owned bool
	if err := tx.QueryRow(ctx, `
select exists(
  select 1 from public.shard_reservation
  where id=$1 and tenant_id=$2 and kind=$3 and resource_id=$4
    and shard_id=$5 and slot_no=$6
    and (not $7::boolean or status='pending')
)`, reservation.ID, s.tenantID, vectorResourceKind, resourceID,
		reservation.ShardID, reservation.SlotNo, pendingOnly).Scan(&owned); err != nil {
		return err
	}
	if !owned {
		return nil
	}
	if _, err := tx.Exec(ctx, `delete from public.shard_reservation where id=$1`, reservation.ID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `
update public.shard_slots set tenant_id=null,resource_id=null
where shard_id=$1 and slot_no=$2 and tenant_id=$3
  and (resource_id is null or resource_id=$4)`,
		reservation.ShardID, reservation.SlotNo, s.tenantID, resourceID)
	return err
}

func (s *Service) createS3Index(ctx context.Context, index Index, createdAt time.Time, placement s3Placement) error {
	var err error
	if placement.Bucket == "" {
		placement, err = s.reserveS3Placement(ctx, index.Bucket, index.Name)
		if err != nil {
			return s.cleanupFailedS3Create(ctx, index, createdAt, s3Placement{}, false, err)
		}
	}

	var operationErr error
	physicalCreated := false
	metadataDeleted := false
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+index.Bucket); err != nil {
			return err
		}
		var currentCreatedAt time.Time
		if err := tx.QueryRow(ctx, `
select created_at from storage.vector_indexes
where bucket_id=$1 and name=$2`, index.Bucket, index.Name).Scan(&currentCreatedAt); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return &NotFoundError{Name: index.Name}
			}
			return err
		}
		if !currentCreatedAt.Equal(createdAt) {
			return &ConflictError{Resource: "vector index", Name: index.Name}
		}

		physicalNeedsCleanup := true
		operationErr = s.s3Store.CreateIndex(ctx, placement.Bucket, placement.Index, index)
		physicalCreated = operationErr == nil
		if errors.Is(operationErr, ErrConflict) {
			// An already-present physical index is an interrupted create to adopt,
			// not something this request owns and may delete during compensation.
			physicalNeedsCleanup = false
			operationErr = nil
		}
		if operationErr == nil {
			if s.coordinationDB == s.db && placement.Reservation != nil {
				operationErr = s.confirmS3PlacementTx(ctx, tx, index.Bucket, index.Name, placement)
				if operationErr != nil {
					operationErr = s3CoordinationError("S3 Vectors shard confirmation failed", operationErr)
				}
			} else {
				operationErr = s.confirmS3Placement(ctx, index.Bucket, index.Name, placement)
			}
		}
		if operationErr == nil {
			return nil
		}

		// Keep the bucket lock while compensating the ambiguous provider call.
		// If physical cleanup fails, roll back and retain logical metadata plus
		// its pending placement so a later Create retry can recover it.
		if physicalNeedsCleanup {
			cleanupCtx := context.WithoutCancel(ctx)
			if deleteErr := s.s3Store.DeleteIndex(cleanupCtx, placement.Bucket, placement.Index); deleteErr != nil && !errors.Is(deleteErr, ErrNotFound) {
				return errors.Join(operationErr, fmt.Errorf("delete possibly-created S3 Vectors index: %w", deleteErr))
			}
		}
		tag, deleteErr := tx.Exec(context.WithoutCancel(ctx), `
delete from storage.vector_indexes
where bucket_id=$1 and name=$2 and created_at=$3`, index.Bucket, index.Name, createdAt)
		if deleteErr != nil {
			return errors.Join(operationErr, deleteErr)
		}
		if tag.RowsAffected() != 1 {
			return errors.Join(operationErr, errors.New("logical vector index generation changed during compensation"))
		}
		metadataDeleted = true
		return nil
	})
	if err != nil {
		if operationErr != nil {
			return errors.Join(operationErr, err)
		}
		landed, checkErr := s.s3CreateCommitLanded(ctx, index, createdAt, placement)
		if checkErr != nil {
			return errors.Join(err, fmt.Errorf("recheck ambiguous S3 Vectors create commit: %w", checkErr))
		}
		if landed {
			return nil
		}
		if physicalCreated {
			return s.cleanupFailedS3Create(ctx, index, createdAt, placement, true, err)
		}
		// A provider Conflict may be an older orphan that this generation was
		// adopting. Do not delete an object this request did not create; retain
		// the logical row/pending reservation so a same-definition retry can
		// adopt it and finish confirmation.
		return err
	}
	if operationErr == nil {
		return nil
	}
	if !metadataDeleted || placement.Reservation == nil {
		return operationErr
	}
	if cancelErr := s.cancelPendingS3PlacementAfterMetadataDelete(ctx, index, placement); cancelErr != nil {
		return errors.Join(operationErr, cancelErr)
	}
	return operationErr
}

// s3CreateCommitLanded resolves an ambiguous transaction result without
// compensating a successfully committed or newer generation. The reservation
// UUID is the cross-system generation fence.
func (s *Service) s3CreateCommitLanded(ctx context.Context, index Index, createdAt time.Time, placement s3Placement) (bool, error) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var metadataMatches bool
	if err := s.db.Super(cleanupCtx, func(tx pgx.Tx) error {
		var currentCreatedAt time.Time
		err := tx.QueryRow(cleanupCtx, `
select created_at from storage.vector_indexes
where bucket_id=$1 and name=$2`, index.Bucket, index.Name).Scan(&currentCreatedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		metadataMatches = currentCreatedAt.Equal(createdAt)
		return nil
	}); err != nil {
		return false, err
	}
	if !metadataMatches {
		return false, errors.New("logical vector index generation changed")
	}
	if !s.multiTenant || placement.Reservation == nil {
		return true, nil
	}
	resolved, err := s.resolveS3Placement(cleanupCtx, index.Bucket, index.Name)
	if err != nil {
		if isNoAvailableS3Shard(err) {
			return false, nil
		}
		return false, err
	}
	if resolved.Reservation == nil || resolved.Reservation.ID != placement.Reservation.ID {
		return false, errors.New("S3 Vectors reservation generation changed")
	}
	return true, nil
}

func (s *Service) cancelPendingS3PlacementAfterMetadataDelete(ctx context.Context, index Index, placement s3Placement) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	return s.db.Super(cleanupCtx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(cleanupCtx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+index.Bucket); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(cleanupCtx, `
select exists(select 1 from storage.vector_indexes where bucket_id=$1 and name=$2)`, index.Bucket, index.Name).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil
		}
		if s.coordinationDB == s.db {
			return s.releaseS3PlacementTxMode(cleanupCtx, tx, index.Bucket, index.Name, placement, true)
		}
		return s.cancelPendingS3Placement(cleanupCtx, index.Bucket, index.Name, placement)
	})
}

// recoverS3Index closes the non-transactional provider crash window. If the
// logical metadata exists but no confirmed shard does, a retry of CreateIndex
// resumes the pending reservation and adopts (Conflict) or creates the
// physical index. An ordinary duplicate with a confirmed placement remains a
// native-compatible ConflictException.
func (s *Service) recoverS3Index(ctx context.Context, requested Index, conflict error) error {
	var operationErr error
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+requested.Bucket); err != nil {
			return err
		}
		stored := Index{Bucket: requested.Bucket}
		if err := tx.QueryRow(ctx, `
select name,data_type,dimension,distance_metric,coalesce(metadata_configuration->'nonFilterableMetadataKeys','[]'::jsonb),created_at
from storage.vector_indexes where bucket_id=$1 and name=$2`, requested.Bucket, requested.Name).Scan(
			&stored.Name, &stored.DataType, &stored.Dimension, &stored.DistanceMetric,
			&stored.NonFilterable, &stored.CreatedAt,
		); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return conflict
			}
			return err
		}
		if !sameS3IndexDefinition(stored, requested) {
			return conflict
		}

		physicalBucket, physicalIndex, err := s.s3Target(requested.Name)
		if err != nil {
			return err
		}
		if !s.multiTenant {
			// SingleShard has no durable pending/confirmed distinction, so an
			// existing logical row is an ordinary duplicate.
			return conflict
		}
		var placement s3Placement
		if s.coordinationDB == s.db {
			placement, err = s.resolveS3PlacementTx(ctx, tx, requested.Bucket, requested.Name, physicalIndex)
		} else {
			placement, err = s.resolveS3Placement(ctx, requested.Bucket, requested.Name)
		}
		if err == nil {
			return conflict
		}
		if s.coordinationDB == s.db && !errors.Is(err, pgx.ErrNoRows) {
			return s3CoordinationError("S3 Vectors shard lookup failed", err)
		}
		if s.coordinationDB != s.db && !isNoAvailableS3Shard(err) {
			return err
		}

		if s.coordinationDB == s.db {
			placement, err = s.reserveS3PlacementTx(ctx, tx, requested.Bucket, requested.Name, physicalIndex)
			if err != nil {
				var provider *S3ProviderError
				if errors.As(err, &provider) {
					return err
				}
				return s3CoordinationError("S3 Vectors shard reservation failed", err)
			}
		} else {
			placement, err = s.reserveS3Placement(ctx, requested.Bucket, requested.Name)
			if err != nil {
				return err
			}
		}
		_ = physicalBucket // the catalog placement, not config order, is authoritative

		physicalNeedsCleanup := true
		operationErr = s.s3Store.CreateIndex(ctx, placement.Bucket, placement.Index, stored)
		if errors.Is(operationErr, ErrConflict) {
			physicalNeedsCleanup = false
			operationErr = nil
		}
		if operationErr == nil {
			if s.coordinationDB == s.db {
				operationErr = s.confirmS3PlacementTx(ctx, tx, requested.Bucket, requested.Name, placement)
				if operationErr != nil {
					operationErr = s3CoordinationError("S3 Vectors shard confirmation failed", operationErr)
				}
			} else {
				operationErr = s.confirmS3Placement(ctx, requested.Bucket, requested.Name, placement)
			}
		}
		if operationErr == nil {
			return nil
		}

		cleanupErrors := []error{}
		if physicalNeedsCleanup {
			if deleteErr := s.s3Store.DeleteIndex(context.WithoutCancel(ctx), placement.Bucket, placement.Index); deleteErr != nil && !errors.Is(deleteErr, ErrNotFound) {
				cleanupErrors = append(cleanupErrors, fmt.Errorf("delete possibly-created S3 Vectors index: %w", deleteErr))
			}
		}
		if len(cleanupErrors) == 0 {
			if s.coordinationDB == s.db {
				err = s.releaseS3PlacementTx(ctx, tx, requested.Bucket, requested.Name, placement)
			} else {
				err = s.releaseS3Placement(context.WithoutCancel(ctx), requested.Bucket, requested.Name, placement)
			}
			if err != nil {
				cleanupErrors = append(cleanupErrors, err)
			}
		}
		if len(cleanupErrors) > 0 {
			operationErr = errors.Join(operationErr, errors.Join(cleanupErrors...))
		}
		// Commit successful compensation while returning the provider error to
		// the caller after the transaction closes.
		return nil
	})
	if err != nil {
		return err
	}
	return operationErr
}

func sameS3IndexDefinition(left, right Index) bool {
	if left.Name != right.Name || left.Bucket != right.Bucket || left.DataType != right.DataType ||
		left.Dimension != right.Dimension || left.DistanceMetric != right.DistanceMetric ||
		len(left.NonFilterable) != len(right.NonFilterable) {
		return false
	}
	for i := range left.NonFilterable {
		if left.NonFilterable[i] != right.NonFilterable[i] {
			return false
		}
	}
	return true
}

func (s *Service) cleanupFailedS3Create(ctx context.Context, index Index, createdAt time.Time, placement s3Placement, physicalNeedsCleanup bool, original error) error {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	cleanupErr := s.db.Super(cleanupCtx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(cleanupCtx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+index.Bucket); err != nil {
			return err
		}
		var currentCreatedAt time.Time
		err := tx.QueryRow(cleanupCtx, `
select created_at from storage.vector_indexes
where bucket_id=$1 and name=$2`, index.Bucket, index.Name).Scan(&currentCreatedAt)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil && !currentCreatedAt.Equal(createdAt) {
			// A different logical generation now owns this physical name and shard
			// resource. Never compensate across that identity boundary.
			return nil
		}
		if err == nil {
			if _, err := tx.Exec(cleanupCtx, `
delete from storage.vector_indexes
where bucket_id=$1 and name=$2 and created_at=$3`, index.Bucket, index.Name, createdAt); err != nil {
				return err
			}
		}
		if placement.Bucket != "" && physicalNeedsCleanup {
			if err := s.s3Store.DeleteIndex(cleanupCtx, placement.Bucket, placement.Index); err != nil && !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("delete possibly-created S3 Vectors index: %w", err)
			}
		}
		if placement.Reservation != nil {
			var err error
			if s.coordinationDB == s.db {
				err = s.releaseS3PlacementTx(cleanupCtx, tx, index.Bucket, index.Name, placement)
			} else {
				err = s.releaseS3Placement(cleanupCtx, index.Bucket, index.Name, placement)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if cleanupErr != nil {
		return errors.Join(original, fmt.Errorf("compensate failed S3 Vectors index creation: %w", cleanupErr))
	}
	return original
}

func (s *Service) deleteS3Index(ctx context.Context, bucket, index string) error {
	var placement s3Placement
	err := s.db.Super(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+bucket); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `
select exists(select 1 from storage.vector_indexes where bucket_id=$1 and name=$2)`, bucket, index).Scan(&exists); err != nil {
			return err
		}

		physicalBucket, physicalIndex, err := s.s3Target(index)
		if err != nil {
			return err
		}
		if !s.multiTenant {
			placement = s3Placement{Bucket: physicalBucket, Index: physicalIndex}
		} else if s.coordinationDB == s.db {
			placement, err = s.resolveS3PlacementTx(ctx, tx, bucket, index, physicalIndex)
			if errors.Is(err, pgx.ErrNoRows) {
				err = s3NoAvailableShard(err)
			}
		} else {
			placement, err = s.resolveS3Placement(ctx, bucket, index)
		}
		if err != nil {
			if !exists && isNoAvailableS3Shard(err) {
				return &NotFoundError{Name: index}
			}
			return err
		}
		// Physical teardown is deliberately before metadata commit. If the
		// metadata transaction aborts, the confirmed placement remains and a
		// retry can safely repeat the provider's idempotent delete.
		if err := s.s3Store.DeleteIndex(ctx, placement.Bucket, placement.Index); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if exists {
			tag, err := tx.Exec(ctx, `delete from storage.vector_indexes where bucket_id=$1 and name=$2`, bucket, index)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return &NotFoundError{Name: index}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if placement.Reservation == nil {
		return nil
	}

	// Release only after the logical delete commits. Re-lock and recheck the
	// metadata generation so a concurrent recreate can adopt the old confirmed
	// placement without a delayed delete freeing it underneath the new owner.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	err = s.db.Super(cleanupCtx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(cleanupCtx, `select pg_advisory_xact_lock(hashtextextended($1,0))`, "go-storage:vector-index-count:"+bucket); err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(cleanupCtx, `
select exists(select 1 from storage.vector_indexes where bucket_id=$1 and name=$2)`, bucket, index).Scan(&exists); err != nil {
			return err
		}
		if exists {
			return nil
		}
		if s.coordinationDB == s.db {
			return s.releaseS3PlacementTx(cleanupCtx, tx, bucket, index, placement)
		}
		return s.releaseS3Placement(cleanupCtx, bucket, index, placement)
	})
	if err != nil {
		return s3CoordinationError("S3 Vectors index was deleted but its shard release is pending retry", err)
	}
	return nil
}

func isNoAvailableS3Shard(err error) bool {
	var provider *S3ProviderError
	return errors.As(err, &provider) && provider.Code == "NoAvailableShard"
}
