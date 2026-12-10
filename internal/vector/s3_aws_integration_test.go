package vector

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestAWSS3VectorsProviderIntegration is deliberately opt-in and destructive
// only to an index whose unique name is created by this test. An absent gate is
// reported as SKIP; once explicitly enabled, missing bucket/identity/network or
// an incompatible provider is a hard failure and must never be reported PASS.
func TestAWSS3VectorsProviderIntegration(t *testing.T) {
	if strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_S3_VECTORS")) != "1" {
		t.Skip("real AWS S3 Vectors gate disabled; set GO_STORAGE_TEST_S3_VECTORS=1")
	}
	bucket := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_S3_VECTORS_BUCKET"))
	if bucket == "" {
		t.Fatal("GO_STORAGE_TEST_S3_VECTORS_BUCKET is required when the real AWS gate is enabled")
	}
	store, err := newAWSS3Store(t.Context(), AWSStoreConfig{
		Region:          firstNonEmpty(os.Getenv("GO_STORAGE_TEST_S3_VECTORS_REGION"), os.Getenv("AWS_REGION"), "us-east-1"),
		AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
		SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken:    os.Getenv("AWS_SESSION_TOKEN"),
	})
	if err != nil {
		t.Fatal(err)
	}
	name := "go-storage-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:24]
	index := Index{DataType: "float32", Dimension: 2, DistanceMetric: "cosine", NonFilterable: []string{"private"}}
	if err := store.CreateIndex(t.Context(), bucket, name, index); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, cancel := contextWithCleanupTimeout()
		defer cancel()
		if err := store.DeleteIndex(cleanupCtx, bucket, name); err != nil && !errors.Is(err, ErrNotFound) {
			t.Errorf("delete real AWS test index: %v", err)
		}
	}()

	items := []Item{
		{Key: "closest", Data: []float64{1, 0}, Metadata: map[string]any{"kind": "red", "score": 10, "private": "hidden"}},
		{Key: "farther", Data: []float64{0, 1}, Metadata: map[string]any{"kind": "blue", "score": 1}},
	}
	if err := retryS3VectorOperation(t, func() error { return store.Put(t.Context(), bucket, name, items) }); err != nil {
		t.Fatal(err)
	}
	listed, next, err := store.List(t.Context(), bucket, name, "", 1, 0, 0, true, true)
	if err != nil || len(listed) != 1 || next == "" {
		t.Fatalf("first real AWS list page = %+v next=%q error=%v", listed, next, err)
	}
	second, _, err := store.List(t.Context(), bucket, name, next, 10, 0, 0, true, true)
	if err != nil || len(second) == 0 {
		t.Fatalf("second real AWS list page = %+v error=%v", second, err)
	}
	got, err := store.Get(t.Context(), bucket, name, []string{"closest"}, true, true)
	if err != nil || len(got) != 1 || got[0].Metadata["kind"] != "red" {
		t.Fatalf("real AWS Get = %+v error=%v", got, err)
	}
	queried, metric, err := store.Query(t.Context(), bucket, name, []float64{1, 0}, map[string]any{"kind": "red"}, 1, true, true)
	if err != nil || metric != "cosine" || len(queried) != 1 || queried[0].Key != "closest" || queried[0].Distance == nil {
		t.Fatalf("real AWS filtered Query = %+v metric=%q error=%v", queried, metric, err)
	}
	if err := store.Delete(t.Context(), bucket, name, []string{"closest", "farther"}); err != nil {
		t.Fatal(err)
	}
}

func retryS3VectorOperation(t *testing.T, operation func() error) error {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var err error
	for {
		if err = operation(); err == nil {
			return nil
		}
		if time.Now().After(deadline) || (!errors.Is(err, ErrNotFound) && !errors.Is(err, ErrProviderFailure)) {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func contextWithCleanupTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 30*time.Second)
}
