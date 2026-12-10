package storage

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

// This test queries GO_STORAGE_TEST_DATABASE_URL without creating rows. Point
// the variable at a disposable PostgreSQL database.
func TestRESTBucketSearchEmptyResultIsJSONArrayIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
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

	service := New(db, nil, "bucket-list-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	buckets, err := service.ListBucketsPage(t.Context(), claims, ListBucketOptions{Search: "%"})
	if err != nil {
		t.Fatal(err)
	}
	if buckets == nil {
		t.Fatal("empty bucket search returned a nil slice")
	}

	encoded, err := json.Marshal(buckets)
	if err != nil {
		t.Fatal(err)
	}
	if got := string(encoded); got != "[]" {
		t.Fatalf("empty bucket search JSON = %s, want []", got)
	}
}
