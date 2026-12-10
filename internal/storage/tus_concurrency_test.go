package storage

import (
	"context"
	"errors"
	"testing"
)

func TestTUSConcurrencySlotsAreBoundedAndSharedByTenants(t *testing.T) {
	service := New(nil, nil, "root")
	service.SetTUSMaxConcurrentUploads(1)
	tenant := service.ForTenant(nil, "tenant")
	if service.tusUploadSlots != tenant.tusUploadSlots {
		t.Fatal("tenant service did not share the process TUS semaphore")
	}
	if err := service.acquireTUSUpload(t.Context()); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := tenant.acquireTUSUpload(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("second acquire error = %v", err)
	}
	service.releaseTUSUpload()
	if err := tenant.acquireTUSUpload(t.Context()); err != nil {
		t.Fatal(err)
	}
	tenant.releaseTUSUpload()
}
