package queue

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// pg-boss create_queue creates and attaches a partition. This test keeps the
// database-side serialization contract exercised because concurrent API and
// worker replicas (including native pg-boss clients) may discover new queue
// names at the same time.
func TestConcurrentQueueCreationIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	const workers = 12
	prefix := "go-storage-concurrent-" + uuid.NewString()
	start := make(chan struct{})
	errorsCh := make(chan error, workers)
	var group sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		worker := worker
		group.Add(1)
		go func() {
			defer group.Done()
			<-start
			name := fmt.Sprintf("%s-%02d", prefix, worker)
			errorsCh <- db.Super(t.Context(), func(tx pgx.Tx) error {
				return ensureQueueTx(t.Context(), tx, name, "standard", 3, "")
			})
		}()
	}
	close(start)
	group.Wait()
	close(errorsCh)
	for queueErr := range errorsCh {
		if queueErr != nil {
			t.Fatalf("concurrent create_queue: %v", queueErr)
		}
	}

	var count int
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		return tx.QueryRow(t.Context(), `select count(*) from pgboss_v10.queue where name like $1`, prefix+"%").Scan(&count)
	}); err != nil {
		t.Fatal(err)
	}
	if count != workers {
		t.Fatalf("created queues = %d, want %d", count, workers)
	}
}
