package storage

import (
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/auth"
)

func TestAuthorizeObjectReadsEmptyInputDoesNotOpenDatabaseScope(t *testing.T) {
	service := &Service{}
	for _, names := range [][]string{nil, {}} {
		objects, err := service.AuthorizeObjectReads(t.Context(), auth.Claims{}, "bucket", names)
		if err != nil {
			t.Fatalf("AuthorizeObjectReads(%v): %v", names, err)
		}
		if objects == nil || len(objects) != 0 {
			t.Fatalf("AuthorizeObjectReads(%v) = %#v, want non-nil empty slice", names, objects)
		}
	}
}
