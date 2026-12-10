package storage

import "testing"

func TestMimeTypeAllowedSupportsNativeSubtypeWildcard(t *testing.T) {
	if !mimeTypeAllowed("image/png", []string{"image/*"}) {
		t.Fatal("image/* did not allow image/png")
	}
	if mimeTypeAllowed("text/plain", []string{"image/*"}) {
		t.Fatal("image/* allowed text/plain")
	}
	if !mimeTypeAllowed("text/plain", []string{"text/plain"}) {
		t.Fatal("exact MIME type did not match")
	}
}

func TestValidateBucketConfiguration(t *testing.T) {
	service := New(nil, nil, "tenant")
	tenantLimit := int64(1_000)
	service.SetTenantLimits(&tenantLimit, nil)

	validLimit := int64(500)
	if err := service.validateBucketConfiguration(&validLimit, []string{"image/*", "text/plain", "*"}); err != nil {
		t.Fatal(err)
	}
	tooLarge := int64(1_001)
	if err := service.validateBucketConfiguration(&tooLarge, nil); err != ErrSize {
		t.Fatalf("oversized bucket limit error = %v", err)
	}
	if err := service.validateBucketConfiguration(nil, []string{"not-a-mime"}); err == nil {
		t.Fatal("invalid MIME configuration accepted")
	}
}
