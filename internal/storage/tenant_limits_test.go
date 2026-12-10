package storage

import (
	"bytes"
	"errors"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/auth"
)

func TestTenantFileSizeLimitPrecedesBucketAccess(t *testing.T) {
	limit := int64(1)
	service := New(nil, nil, "tenant")
	service.SetTenantLimits(&limit, nil)
	claims := auth.Claims{Raw: map[string]any{}}
	if _, err := service.Upload(t.Context(), claims, "bucket", "object", bytes.NewReader([]byte("xx")), 2, "text/plain", "", false); !errors.Is(err, ErrSize) {
		t.Fatalf("Upload error = %v, want ErrSize", err)
	}
	if _, err := service.CreateResumable(t.Context(), claims, "bucket", "object", 2, "text/plain", "", false, nil); !errors.Is(err, ErrSize) {
		t.Fatalf("CreateResumable error = %v, want ErrSize", err)
	}
}
