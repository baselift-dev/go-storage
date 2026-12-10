package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func (q *Queue) EnqueueEmptyBucket(ctx context.Context, event storage.EmptyBucketEvent) (bool, error) {
	if !q.cfg.PGQueueEnabled {
		return false, nil
	}
	if !validQueueNamespaceComponent(event.TenantID) || !validQueueNamespaceComponent(event.BucketID) || event.Before.IsZero() {
		return false, fmt.Errorf("invalid empty bucket event")
	}
	payload := objectAdminDeleteAllBeforeJob{
		Before:   event.Before.UTC().Format(time.RFC3339Nano),
		BucketID: event.BucketID,
	}
	payload.Tenant.Ref = event.TenantID
	raw, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	if err := q.enqueueWithPolicy(ctx, ObjectAdminDeleteAllBeforeQueueName, raw, event.TenantID+"/"+event.BucketID, 0, 10, "standard"); err != nil {
		return false, err
	}
	return true, nil
}
