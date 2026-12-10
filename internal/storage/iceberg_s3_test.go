package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/blob"
)

type icebergBucketStoreStub struct {
	putBucket      string
	putKey         string
	putBody        string
	deleted        bool
	complete       []minio.CompletePart
	completeCall   bool
	multipartParts []minio.ObjectPart
	listPageSize   int
	listCalls      int
	putPartCalls   int
}

type icebergNativeCopyStoreStub struct {
	*icebergBucketStoreStub
	destination   minio.CopyDestOptions
	source        minio.CopySrcOptions
	providerETag  string
	partStart     int64
	partLength    int64
	partHeaders   map[string]string
	copyCalls     int
	copyPartCalls int
}

type icebergTaggedMultipartStoreStub struct {
	*icebergBucketStoreStub
	createCalls int
	metadata    map[string]string
	tags        map[string]string
}

type icebergFallbackRangeCopyStoreStub struct {
	*icebergBucketStoreStub
	getCalls       int
	rangeCalls     int
	putPartPayload string
}

func (s *icebergFallbackRangeCopyStoreStub) GetObject(_ context.Context, _, _ string) (io.ReadCloser, minio.ObjectInfo, error) {
	s.getCalls++
	return io.NopCloser(strings.NewReader("0123456789")), minio.ObjectInfo{
		ETag: "snapshot-etag", Size: 10, ContentType: "application/octet-stream", LastModified: time.Unix(10, 0),
	}, nil
}

func (s *icebergFallbackRangeCopyStoreStub) GetObjectRange(_ context.Context, _, _ string, _, _ int64) (io.ReadCloser, minio.ObjectInfo, error) {
	s.rangeCalls++
	return io.NopCloser(strings.NewReader("replacement")), minio.ObjectInfo{ETag: "replacement-etag", Size: 11}, nil
}

func (s *icebergFallbackRangeCopyStoreStub) PutMultipartPart(_ context.Context, _, _, _ string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	payload, err := io.ReadAll(body)
	if err != nil {
		return minio.ObjectPart{}, err
	}
	s.putPartPayload = string(payload)
	return minio.ObjectPart{PartNumber: number, ETag: "part-etag", Size: size}, nil
}

type icebergMutableCompleteStoreStub struct {
	*icebergBucketStoreStub
	mutated bool
}

func (s *icebergMutableCompleteStoreStub) ListMultipartParts(ctx context.Context, bucket, key, uploadID string, marker, maxParts int) (minio.ListObjectPartsResult, error) {
	result, err := s.icebergBucketStoreStub.ListMultipartParts(ctx, bucket, key, uploadID, marker, maxParts)
	if err == nil && !result.IsTruncated && !s.mutated {
		s.mutated = true
		// Simulate an out-of-band provider overwrite after the quota snapshot.
		s.multipartParts = []minio.ObjectPart{{PartNumber: 1, ETag: "replacement-etag", Size: 100}}
	}
	return result, err
}

func (s *icebergMutableCompleteStoreStub) CompleteMultipartUpload(_ context.Context, _, _, _ string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	for _, requested := range parts {
		matched := false
		for _, current := range s.multipartParts {
			if current.PartNumber == requested.PartNumber && trimS3ETag(current.ETag) == trimS3ETag(requested.ETag) {
				matched = true
				break
			}
		}
		if !matched {
			return minio.UploadInfo{}, ErrInvalidPart
		}
	}
	s.completeCall = true
	return minio.UploadInfo{ETag: "complete-etag"}, nil
}

func (s *icebergTaggedMultipartStoreStub) CreateMultipartUploadWithTags(_ context.Context, _, _ string, _, _ string, metadata, objectTags map[string]string) (string, error) {
	s.createCalls++
	s.metadata = cloneStringMap(metadata)
	s.tags = cloneStringMap(objectTags)
	return "tagged-upload-id", nil
}

func (s *icebergNativeCopyStoreStub) CopyObject(_ context.Context, destination minio.CopyDestOptions, source minio.CopySrcOptions) (minio.UploadInfo, error) {
	s.copyCalls++
	s.destination, s.source = destination, source
	if s.providerETag != "" && trimS3ETag(source.MatchETag) != s.providerETag {
		return minio.UploadInfo{}, ErrPreconditionFailed
	}
	return minio.UploadInfo{ETag: "native-copy-etag", LastModified: time.Unix(30, 0)}, nil
}

func (s *icebergNativeCopyStoreStub) CopyObjectPart(_ context.Context, _, _, _, _, _ string, number int, start, length int64, headers map[string]string) (minio.CompletePart, error) {
	s.copyPartCalls++
	s.partStart, s.partLength, s.partHeaders = start, length, headers
	if s.providerETag != "" && trimS3ETag(headers["x-amz-copy-source-if-match"]) != s.providerETag {
		return minio.CompletePart{}, ErrPreconditionFailed
	}
	return minio.CompletePart{PartNumber: number, ETag: "native-part-etag"}, nil
}

func (s *icebergBucketStoreStub) Put(context.Context, string, io.Reader, int64, string, map[string]string) (string, error) {
	return "", errors.New("ordinary Put must not be called")
}
func (s *icebergBucketStoreStub) Get(context.Context, string) (io.ReadCloser, minio.ObjectInfo, error) {
	return nil, minio.ObjectInfo{}, errors.New("ordinary Get must not be called")
}
func (s *icebergBucketStoreStub) Delete(context.Context, string) error {
	return errors.New("ordinary Delete must not be called")
}
func (s *icebergBucketStoreStub) PutObject(_ context.Context, bucket, key string, body io.Reader, _ int64, _ string, _ string, _ map[string]string) (minio.UploadInfo, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	s.putBucket, s.putKey, s.putBody = bucket, key, string(raw)
	return minio.UploadInfo{ETag: "put-etag", Size: int64(len(raw)), LastModified: time.Unix(10, 0)}, nil
}
func (s *icebergBucketStoreStub) GetObject(_ context.Context, bucket, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	s.putBucket, s.putKey = bucket, key
	return io.NopCloser(strings.NewReader("payload")), minio.ObjectInfo{ETag: "get-etag", Size: 7, ContentType: "application/octet-stream", LastModified: time.Unix(10, 0)}, nil
}
func (s *icebergBucketStoreStub) GetObjectRange(_ context.Context, bucket, key string, start, end int64) (io.ReadCloser, minio.ObjectInfo, error) {
	s.putBucket, s.putKey = bucket, key
	payload := "payload"
	return io.NopCloser(strings.NewReader(payload[start : end+1])), minio.ObjectInfo{ETag: "get-etag", Size: int64(len(payload)), ContentType: "application/octet-stream"}, nil
}
func (s *icebergBucketStoreStub) DeleteObject(_ context.Context, bucket, key string) error {
	s.putBucket, s.putKey, s.deleted = bucket, key, true
	return nil
}
func (s *icebergBucketStoreStub) CreateMultipartUpload(context.Context, string, string, string, string, map[string]string) (string, error) {
	return "upload-id", nil
}
func (s *icebergBucketStoreStub) PutMultipartPart(_ context.Context, _ string, _ string, _ string, number int, _ io.Reader, size int64) (minio.ObjectPart, error) {
	s.putPartCalls++
	part := minio.ObjectPart{PartNumber: number, ETag: "part-etag", Size: size}
	replaced := false
	for index := range s.multipartParts {
		if s.multipartParts[index].PartNumber == number {
			s.multipartParts[index] = part
			replaced = true
			break
		}
	}
	if !replaced {
		s.multipartParts = append(s.multipartParts, part)
	}
	return part, nil
}
func (s *icebergBucketStoreStub) ListMultipartParts(_ context.Context, _, _, _ string, marker, maxParts int) (minio.ListObjectPartsResult, error) {
	s.listCalls++
	parts := append([]minio.ObjectPart(nil), s.multipartParts...)
	sort.Slice(parts, func(i, j int) bool { return parts[i].PartNumber < parts[j].PartNumber })
	filtered := parts[:0]
	for _, part := range parts {
		if part.PartNumber > marker {
			filtered = append(filtered, part)
		}
	}
	if s.listPageSize > 0 && s.listPageSize < maxParts {
		maxParts = s.listPageSize
	}
	truncated := len(filtered) > maxParts
	if truncated {
		filtered = filtered[:maxParts]
	}
	next := 0
	if truncated && len(filtered) > 0 {
		next = filtered[len(filtered)-1].PartNumber
	}
	return minio.ListObjectPartsResult{
		PartNumberMarker: marker, NextPartNumberMarker: next, MaxParts: maxParts,
		IsTruncated: truncated, ObjectParts: append([]minio.ObjectPart(nil), filtered...),
	}, nil
}
func (s *icebergBucketStoreStub) CompleteMultipartUpload(_ context.Context, _ string, _ string, _ string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	s.completeCall = true
	s.complete = append([]minio.CompletePart(nil), parts...)
	return minio.UploadInfo{ETag: "complete-etag"}, nil
}
func (s *icebergBucketStoreStub) AbortMultipartUpload(context.Context, string, string, string) error {
	return nil
}

func TestIcebergS3ObjectOperationsBypassMetadataAndTenantPrefix(t *testing.T) {
	backend := &icebergBucketStoreStub{}
	service := New(nil, backend, "tenant-a")
	object, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/data.parquet", bytes.NewBufferString("payload"), 7, "application/parquet", "no-cache", map[string]string{"source": "test"})
	if err != nil {
		t.Fatalf("PutIcebergS3Object() error = %v", err)
	}
	if backend.putBucket != "physical--table-s3" || backend.putKey != "namespace/table/data.parquet" || backend.putBody != "payload" {
		t.Fatalf("direct Put target = (%q, %q, %q)", backend.putBucket, backend.putKey, backend.putBody)
	}
	if object.ETag != "put-etag" {
		t.Fatalf("Put ETag = %q", object.ETag)
	}

	got, body, err := service.GetIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/data.parquet")
	if err != nil {
		t.Fatalf("GetIcebergS3Object() error = %v", err)
	}
	defer body.Close()
	raw, _ := io.ReadAll(body)
	if got.ETag != "get-etag" || string(raw) != "payload" {
		t.Fatalf("GetIcebergS3Object() = (%#v, %q)", got, raw)
	}

	got, body, err = service.GetIcebergS3ObjectRange(t.Context(), "physical--table-s3", "namespace/table/data.parquet", 1, 3)
	if err != nil {
		t.Fatalf("GetIcebergS3ObjectRange() error = %v", err)
	}
	raw, _ = io.ReadAll(body)
	_ = body.Close()
	if got.Size != 7 || string(raw) != "ayl" {
		t.Fatalf("GetIcebergS3ObjectRange() = (%#v, %q)", got, raw)
	}

	if err := service.DeleteIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/data.parquet"); err != nil {
		t.Fatalf("DeleteIcebergS3Object() error = %v", err)
	}
	if !backend.deleted {
		t.Fatal("direct Delete was not called")
	}
}

func TestIcebergS3EmptyFolderPlaceholderMustBeEmpty(t *testing.T) {
	backend := &icebergBucketStoreStub{}
	service := New(nil, backend, "tenant-a")
	const key = "namespace/table/folder/.emptyFolderPlaceholder"

	for _, test := range []struct {
		name string
		body string
		size int64
	}{
		{name: "known nonzero", body: "x", size: 1},
		{name: "unknown nonzero", body: "x", size: -1},
		{name: "false zero declaration", body: "x", size: 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", key, strings.NewReader(test.body), test.size, "application/octet-stream", "", nil); !errors.Is(err, ErrSize) {
				t.Fatalf("PutIcebergS3Object() error = %v, want ErrSize", err)
			}
			if backend.putKey != "" {
				t.Fatalf("backend was called for nonempty placeholder: %q", backend.putKey)
			}
		})
	}

	if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", key, strings.NewReader(""), 0, "application/octet-stream", "", nil); err != nil {
		t.Fatalf("zero-byte PutIcebergS3Object(): %v", err)
	}
	if backend.putKey != key || backend.putBody != "" {
		t.Fatalf("zero-byte placeholder backend target = (%q, %q)", backend.putKey, backend.putBody)
	}
}

func TestCompleteIcebergS3MultipartRequiresAscendingParts(t *testing.T) {
	backend := &icebergBucketStoreStub{multipartParts: []minio.ObjectPart{
		{PartNumber: 1, ETag: "etag-1", Size: 3},
		{PartNumber: 2, ETag: "etag-2", Size: 4},
	}}
	service := New(nil, backend, "tenant-a")
	_, err := service.CompleteIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", []IcebergS3CompletePart{
		{Number: 1, ETag: "etag-1"},
		{Number: 2, ETag: `"etag-2"`},
	})
	if err != nil {
		t.Fatalf("CompleteIcebergS3Multipart() error = %v", err)
	}
	if !backend.completeCall || len(backend.complete) != 2 {
		t.Fatalf("complete call = %v, parts = %#v", backend.completeCall, backend.complete)
	}
	if backend.complete[0].PartNumber != 1 || backend.complete[0].ETag != "etag-1" || backend.complete[1].PartNumber != 2 || backend.complete[1].ETag != "etag-2" {
		t.Fatalf("ordered parts = %#v", backend.complete)
	}

	tests := []struct {
		name    string
		parts   []IcebergS3CompletePart
		wantErr error
	}{
		{name: "empty", wantErr: ErrInvalidIcebergS3Request},
		{name: "zero part", parts: []IcebergS3CompletePart{{Number: 0, ETag: "etag"}}, wantErr: ErrInvalidIcebergS3Request},
		{name: "too large", parts: []IcebergS3CompletePart{{Number: 10001, ETag: "etag"}}, wantErr: ErrInvalidIcebergS3Request},
		{name: "empty etag", parts: []IcebergS3CompletePart{{Number: 1}}, wantErr: ErrInvalidIcebergS3Request},
		{name: "duplicate", parts: []IcebergS3CompletePart{{Number: 1, ETag: "a"}, {Number: 1, ETag: "b"}}, wantErr: ErrInvalidPartOrder},
		{name: "out of order", parts: []IcebergS3CompletePart{{Number: 2, ETag: "b"}, {Number: 1, ETag: "a"}}, wantErr: ErrInvalidPartOrder},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := service.CompleteIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", tt.parts); !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestIcebergS3ProviderSideCopyOptionsAndPartRange(t *testing.T) {
	backend := &icebergNativeCopyStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{}}
	service := New(nil, backend, "tenant-a")
	modifiedSince := time.Unix(-1, 0)
	object, err := service.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", IcebergS3CopyOptions{
		ReplaceMetadata: true,
		ContentType:     "application/parquet",
		CacheControl:    "no-cache",
		Metadata:        map[string]string{"origin": "replacement"},
		ReplaceTags:     true,
		Tags:            map[string]string{"scope": "destination"},
		Conditions:      CopyConditions{IfMatch: `"get-etag"`, IfModifiedSince: &modifiedSince},
	})
	if err != nil {
		t.Fatalf("CopyIcebergS3Object() error = %v", err)
	}
	if object.ETag != "native-copy-etag" || backend.source.Bucket != "source--table-s3" || backend.source.MatchETag != `"get-etag"` {
		t.Fatalf("copy result/source = %#v / %#v", object, backend.source)
	}
	if !backend.destination.ReplaceMetadata || backend.destination.UserMetadata["Content-Type"] != "application/parquet" || backend.destination.UserMetadata["Cache-Control"] != "no-cache" || backend.destination.UserMetadata["origin"] != "replacement" {
		t.Fatalf("copy destination metadata = %#v", backend.destination)
	}
	if !backend.destination.ReplaceTags || backend.destination.UserTags["scope"] != "destination" {
		t.Fatalf("copy destination tags = %#v", backend.destination)
	}

	part, err := service.CopyIcebergS3MultipartPart(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", "upload-id", 3, 1, 4, true, CopyConditions{IfNoneMatch: `"other"`})
	if err != nil {
		t.Fatalf("CopyIcebergS3MultipartPart() error = %v", err)
	}
	if part.ETag != "native-part-etag" || part.Size != 4 || backend.partStart != 1 || backend.partLength != 4 || backend.partHeaders["x-amz-copy-source-if-none-match"] != `"other"` {
		t.Fatalf("copy part/result = %#v start=%d length=%d headers=%#v", part, backend.partStart, backend.partLength, backend.partHeaders)
	}

	tooOld := time.Unix(-1, 0)
	if _, err := service.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/rejected.parquet", IcebergS3CopyOptions{Conditions: CopyConditions{IfUnmodifiedSince: &tooOld}}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale copy condition error = %v, want ErrPreconditionFailed", err)
	}
	if backend.destination.Object == "namespace/table/rejected.parquet" {
		t.Fatal("provider copy was called after a failed precondition")
	}

	// A successful If-Match takes precedence over an otherwise failing
	// If-Unmodified-Since. The stale date must not leak into the provider guard
	// after the observed ETag has been pinned.
	backend.destination = minio.CopyDestOptions{}
	if _, err := service.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/precedence.parquet", IcebergS3CopyOptions{Conditions: CopyConditions{
		IfMatch:           `"get-etag"`,
		IfUnmodifiedSince: &tooOld,
	}}); err != nil {
		t.Fatalf("If-Match precedence CopyObject error = %v", err)
	}
	if !backend.source.MatchUnmodifiedSince.IsZero() {
		t.Fatalf("provider received ignored If-Unmodified-Since = %v", backend.source.MatchUnmodifiedSince)
	}

	if _, err := service.CopyIcebergS3MultipartPart(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", "upload-id", 4, 0, 0, false, CopyConditions{
		IfMatch:           `"get-etag"`,
		IfUnmodifiedSince: &tooOld,
	}); err != nil {
		t.Fatalf("If-Match precedence UploadPartCopy error = %v", err)
	}
	if _, ok := backend.partHeaders["x-amz-copy-source-if-unmodified-since"]; ok {
		t.Fatalf("provider received ignored If-Unmodified-Since header: %#v", backend.partHeaders)
	}
}

func TestIcebergS3ProviderCopyPinsObservedSourceGeneration(t *testing.T) {
	backend := &icebergNativeCopyStoreStub{
		icebergBucketStoreStub: &icebergBucketStoreStub{},
		// GetObject observes get-etag, then this simulates an overwrite before
		// the provider-side copy begins.
		providerETag: "replacement-etag",
	}
	service := New(nil, backend, "tenant-a")

	_, err := service.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", IcebergS3CopyOptions{})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("generation-raced CopyObject error = %v, want ErrPreconditionFailed", err)
	}
	if backend.source.MatchETag != `"get-etag"` || backend.copyCalls != 1 {
		t.Fatalf("provider CopyObject generation guard = %q, calls = %d", backend.source.MatchETag, backend.copyCalls)
	}

	_, err = service.CopyIcebergS3MultipartPart(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", "upload-id", 1, 0, 0, false, CopyConditions{})
	if !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("generation-raced UploadPartCopy error = %v, want ErrPreconditionFailed", err)
	}
	if backend.partHeaders["x-amz-copy-source-if-match"] != `"get-etag"` || backend.copyPartCalls != 1 {
		t.Fatalf("provider UploadPartCopy generation guard = %q, calls = %d", backend.partHeaders["x-amz-copy-source-if-match"], backend.copyPartCalls)
	}
}

func TestIcebergS3FallbackRangeCopyUsesObservedOpenSnapshot(t *testing.T) {
	backend := &icebergFallbackRangeCopyStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{}}
	service := New(nil, backend, "tenant-a")

	part, err := service.CopyIcebergS3MultipartPart(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", "upload-id", 1, 2, 5, true, CopyConditions{})
	if err != nil {
		t.Fatalf("fallback UploadPartCopy error = %v", err)
	}
	if part.Size != 4 || backend.putPartPayload != "2345" {
		t.Fatalf("fallback UploadPartCopy = %#v payload %q", part, backend.putPartPayload)
	}
	if backend.getCalls != 1 || backend.rangeCalls != 0 {
		t.Fatalf("source snapshot opens = %d, ranged reopens = %d; want 1/0", backend.getCalls, backend.rangeCalls)
	}
}

func TestCompleteIcebergS3MultipartRequiresSnapshotMembershipAndETag(t *testing.T) {
	backend := &icebergBucketStoreStub{multipartParts: []minio.ObjectPart{{PartNumber: 1, ETag: "etag-1", Size: 3}}}
	service := New(nil, backend, "tenant-a")

	for _, test := range []struct {
		name string
		part IcebergS3CompletePart
	}{
		{name: "missing", part: IcebergS3CompletePart{Number: 2, ETag: "etag-2"}},
		{name: "mismatched etag", part: IcebergS3CompletePart{Number: 1, ETag: "different"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend.completeCall = false
			_, err := service.CompleteIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", []IcebergS3CompletePart{test.part})
			if !errors.Is(err, ErrInvalidPart) {
				t.Fatalf("CompleteMultipartUpload error = %v, want ErrInvalidPart", err)
			}
			if backend.completeCall {
				t.Fatal("provider complete called for a part outside the validated snapshot")
			}
		})
	}
}

func TestCompleteIcebergS3MultipartProviderRejectsChangedSnapshot(t *testing.T) {
	limit := int64(10)
	backend := &icebergMutableCompleteStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{
		multipartParts: []minio.ObjectPart{{PartNumber: 1, ETag: "snapshot-etag", Size: 4}},
	}}
	service := New(nil, backend, "tenant-a")
	service.SetTenantLimits(&limit, nil)

	_, err := service.CompleteIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", []IcebergS3CompletePart{{Number: 1, ETag: "snapshot-etag"}})
	if !errors.Is(err, ErrInvalidPart) {
		t.Fatalf("out-of-band replacement error = %v, want ErrInvalidPart", err)
	}
	if backend.completeCall {
		t.Fatal("provider accepted a completion after the selected part generation changed")
	}
}

func TestIcebergS3RejectsTraversalAndUnsupportedBackend(t *testing.T) {
	backend := &icebergBucketStoreStub{}
	service := New(nil, backend, "tenant-a")
	if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/../other", strings.NewReader("x"), 1, "", "", nil); !errors.Is(err, ErrInvalidIcebergS3Request) {
		t.Fatalf("traversal error = %v, want ErrInvalidIcebergS3Request", err)
	}
	if backend.putKey != "" {
		t.Fatalf("backend called for rejected key %q", backend.putKey)
	}

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fileService := New(nil, fileStore, "tenant-a")
	if _, err := fileService.CreateIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "", "", nil); !errors.Is(err, ErrBackendUnsupported) {
		t.Fatalf("file multipart error = %v, want ErrBackendUnsupported", err)
	}
}

func TestIcebergS3TaggedMultipartIsAtomicAndRequiresCapability(t *testing.T) {
	base := &icebergBucketStoreStub{}
	service := New(nil, base, "tenant-a")
	if _, err := service.CreateIcebergS3MultipartWithTags(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "application/parquet", "no-cache", map[string]string{"origin": "test"}, map[string]string{"scope": "iceberg"}); !errors.Is(err, ErrBackendUnsupported) {
		t.Fatalf("unsupported tagged multipart error = %v, want ErrBackendUnsupported", err)
	}

	tagged := &icebergTaggedMultipartStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{}}
	service = New(nil, tagged, "tenant-a")
	uploadID, err := service.CreateIcebergS3MultipartWithTags(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "application/parquet", "no-cache", map[string]string{"origin": "test"}, map[string]string{"scope": "iceberg"})
	if err != nil {
		t.Fatalf("CreateIcebergS3MultipartWithTags() error = %v", err)
	}
	if uploadID != "tagged-upload-id" || tagged.createCalls != 1 || tagged.metadata["origin"] != "test" || tagged.tags["scope"] != "iceberg" {
		t.Fatalf("tagged multipart = id:%q calls:%d metadata:%#v tags:%#v", uploadID, tagged.createCalls, tagged.metadata, tagged.tags)
	}
}

func TestIcebergS3StreamingCopyRejectsBackendWithoutTagCapability(t *testing.T) {
	backend := &icebergBucketStoreStub{}
	service := New(nil, backend, "tenant-a")
	_, err := service.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", IcebergS3CopyOptions{})
	if !errors.Is(err, ErrBackendUnsupported) {
		t.Fatalf("COPY tags without BucketTagStore error = %v, want ErrBackendUnsupported", err)
	}
	if backend.putBody != "" {
		t.Fatalf("fallback copy wrote body before rejecting unsupported tags: %q", backend.putBody)
	}
}

func TestIcebergS3TenantLimitAppliesToPutAndCopy(t *testing.T) {
	limit := int64(6)

	backend := &icebergBucketStoreStub{}
	service := New(nil, backend, "tenant-a")
	service.SetTenantLimits(&limit, nil)
	if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/declared.parquet", strings.NewReader("1234567"), 7, "", "", nil); !errors.Is(err, ErrSize) {
		t.Fatalf("declared oversized PUT error = %v, want ErrSize", err)
	}
	if backend.putKey != "" {
		t.Fatalf("backend committed declared oversized PUT to %q", backend.putKey)
	}
	if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/streamed.parquet", strings.NewReader("1234567"), -1, "", "", nil); !errors.Is(err, ErrSize) {
		t.Fatalf("streamed oversized PUT error = %v, want ErrSize", err)
	}
	if backend.putKey != "" {
		t.Fatalf("backend committed streamed oversized PUT to %q", backend.putKey)
	}
	if _, err := service.PutIcebergS3Object(t.Context(), "physical--table-s3", "namespace/table/exact.parquet", strings.NewReader("123456"), limit, "", "", nil); err != nil {
		t.Fatalf("exact-limit PUT error = %v", err)
	}

	copyBackend := &icebergNativeCopyStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{}}
	copyService := New(nil, copyBackend, "tenant-a")
	copyService.SetTenantLimits(&limit, nil)
	if _, err := copyService.CopyIcebergS3Object(t.Context(), "source--table-s3", "namespace/table/source.parquet", "destination--table-s3", "namespace/table/destination.parquet", IcebergS3CopyOptions{}); !errors.Is(err, ErrSize) {
		t.Fatalf("oversized CopyObject error = %v, want ErrSize", err)
	}
	if copyBackend.destination.Object != "" {
		t.Fatalf("provider CopyObject called for oversized source: %#v", copyBackend.destination)
	}
}

func TestIcebergS3TenantLimitAppliesToMultipartCumulativeSize(t *testing.T) {
	limit := int64(10)
	backend := &icebergNativeCopyStoreStub{icebergBucketStoreStub: &icebergBucketStoreStub{
		multipartParts: []minio.ObjectPart{{PartNumber: 1, ETag: "etag-1", Size: 6}},
	}}
	service := New(nil, backend, "tenant-a")
	service.SetTenantLimits(&limit, nil)

	// Staging does not hold a PostgreSQL transaction for the duration of a slow
	// provider upload. Each part is bounded individually; the exact selected
	// aggregate is the CompleteMultipartUpload safety boundary.
	if _, err := service.PutIcebergS3MultipartPart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", 2, strings.NewReader("12345"), 5); err != nil {
		t.Fatalf("staged cumulative UploadPart error = %v", err)
	}
	if backend.putPartCalls != 1 {
		t.Fatalf("provider PutMultipartPart calls = %d, want 1", backend.putPartCalls)
	}

	if _, err := service.PutIcebergS3MultipartPart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", 3, strings.NewReader("12345678901"), limit+1); !errors.Is(err, ErrSize) {
		t.Fatalf("individually oversized UploadPart error = %v, want ErrSize", err)
	}
	if backend.putPartCalls != 1 {
		t.Fatalf("provider PutMultipartPart calls = %d, want 1", backend.putPartCalls)
	}

	if _, err := service.CopyIcebergS3MultipartPart(t.Context(), "source--table-s3", "namespace/table/source.parquet", "physical--table-s3", "namespace/table/data.parquet", "upload-id", 2, 0, 0, false, CopyConditions{}); err != nil {
		t.Fatalf("staged cumulative UploadPartCopy error = %v", err)
	}
	if backend.copyPartCalls != 1 {
		t.Fatalf("provider CopyObjectPart calls = %d, want 1", backend.copyPartCalls)
	}

	backend.multipartParts = []minio.ObjectPart{
		{PartNumber: 1, ETag: "etag-1", Size: 6},
		{PartNumber: 2, ETag: "etag-2", Size: 5},
	}
	backend.listPageSize = 1
	backend.listCalls = 0
	if _, err := service.CompleteIcebergS3Multipart(t.Context(), "physical--table-s3", "namespace/table/data.parquet", "upload-id", []IcebergS3CompletePart{
		{Number: 1, ETag: "etag-1"},
		{Number: 2, ETag: "etag-2"},
	}); !errors.Is(err, ErrSize) {
		t.Fatalf("oversized CompleteMultipartUpload error = %v, want ErrSize", err)
	}
	if backend.completeCall {
		t.Fatal("provider CompleteMultipartUpload called for oversized part set")
	}
	if backend.listCalls < 2 {
		t.Fatalf("multipart quota inspected %d provider pages, want at least 2", backend.listCalls)
	}
}
