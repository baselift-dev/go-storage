package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/minio/minio-go/v7"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/iceberg"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

type icebergS3BackendStub struct {
	putBucket       string
	putKey          string
	putBody         string
	putContentType  string
	putCacheControl string
	putMetadata     map[string]string
	getBody         string
	getETag         string
	getModified     time.Time
	partBody        string
	tags            map[string]string
	tagDeleteCalls  int
	deleteCalls     int
	createUploadID  string
	createTags      map[string]string
	createCalls     int
	part            minio.ObjectPart
	list            minio.ListObjectPartsResult
	completedParts  []minio.CompletePart
	abortCalls      int
	unexpectedError error
}

type icebergS3ErrorReader struct{ err error }

func (r icebergS3ErrorReader) Read([]byte) (int, error) { return 0, r.err }

func (s *icebergS3BackendStub) Put(context.Context, string, io.Reader, int64, string, map[string]string) (string, error) {
	return "", errors.New("ordinary Put must not be called")
}
func (s *icebergS3BackendStub) Get(context.Context, string) (io.ReadCloser, minio.ObjectInfo, error) {
	return nil, minio.ObjectInfo{}, errors.New("ordinary Get must not be called")
}
func (s *icebergS3BackendStub) Delete(context.Context, string) error {
	return errors.New("ordinary Delete must not be called")
}
func (s *icebergS3BackendStub) PutObject(_ context.Context, bucket, key string, body io.Reader, _ int64, contentType, cacheControl string, metadata map[string]string) (minio.UploadInfo, error) {
	if s.unexpectedError != nil {
		return minio.UploadInfo{}, s.unexpectedError
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	s.putBucket, s.putKey, s.putBody = bucket, key, string(raw)
	s.putContentType, s.putCacheControl, s.putMetadata = contentType, cacheControl, metadata
	return minio.UploadInfo{ETag: "put-etag", Size: int64(len(raw))}, nil
}
func (s *icebergS3BackendStub) PutObjectWithTags(ctx context.Context, bucket, key string, body io.Reader, size int64, contentType, cacheControl string, metadata, values map[string]string) (minio.UploadInfo, error) {
	result, err := s.PutObject(ctx, bucket, key, body, size, contentType, cacheControl, metadata)
	if err != nil {
		return result, err
	}
	if err := s.PutObjectTags(ctx, bucket, key, values); err != nil {
		return minio.UploadInfo{}, err
	}
	return result, nil
}
func (s *icebergS3BackendStub) GetObject(_ context.Context, bucket, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	if s.unexpectedError != nil {
		return nil, minio.ObjectInfo{}, s.unexpectedError
	}
	s.putBucket, s.putKey = bucket, key
	body := s.getBody
	etag := s.getETag
	if etag == "" {
		etag = "get-etag"
	}
	modified := s.getModified
	if modified.IsZero() {
		modified = time.Unix(20, 0)
	}
	return io.NopCloser(strings.NewReader(body)), minio.ObjectInfo{
		ETag:         etag,
		Size:         int64(len(body)),
		ContentType:  "text/plain",
		LastModified: modified,
		Metadata:     http.Header{"Cache-Control": []string{"max-age=60"}},
		UserMetadata: map[string]string{"source": "iceberg"},
	}, nil
}
func (s *icebergS3BackendStub) GetObjectRange(_ context.Context, bucket, key string, start, end int64) (io.ReadCloser, minio.ObjectInfo, error) {
	if s.unexpectedError != nil {
		return nil, minio.ObjectInfo{}, s.unexpectedError
	}
	s.putBucket, s.putKey = bucket, key
	body := s.getBody
	return io.NopCloser(strings.NewReader(body[start : end+1])), minio.ObjectInfo{
		ETag: "get-etag", Size: int64(len(body)), ContentType: "application/octet-stream",
		LastModified: time.Unix(20, 0), UserMetadata: map[string]string{"source": "iceberg"},
	}, nil
}
func (s *icebergS3BackendStub) DeleteObject(_ context.Context, bucket, key string) error {
	s.putBucket, s.putKey = bucket, key
	s.deleteCalls++
	return s.unexpectedError
}
func (s *icebergS3BackendStub) CreateMultipartUpload(context.Context, string, string, string, string, map[string]string) (string, error) {
	if s.unexpectedError != nil {
		return "", s.unexpectedError
	}
	s.createCalls++
	return s.createUploadID, nil
}
func (s *icebergS3BackendStub) CreateMultipartUploadWithTags(_ context.Context, _, _ string, _, _ string, _ map[string]string, values map[string]string) (string, error) {
	if s.unexpectedError != nil {
		return "", s.unexpectedError
	}
	s.createCalls++
	s.createTags = make(map[string]string, len(values))
	for key, value := range values {
		s.createTags[key] = value
	}
	return s.createUploadID, nil
}
func (s *icebergS3BackendStub) PutMultipartPart(_ context.Context, _ string, _ string, _ string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	if s.unexpectedError != nil {
		return minio.ObjectPart{}, s.unexpectedError
	}
	raw, err := io.ReadAll(body)
	if err != nil {
		return minio.ObjectPart{}, err
	}
	s.partBody = string(raw)
	part := s.part
	part.PartNumber = number
	part.Size = size
	return part, nil
}
func (s *icebergS3BackendStub) GetObjectTags(context.Context, string, string) (map[string]string, error) {
	if s.unexpectedError != nil {
		return nil, s.unexpectedError
	}
	result := make(map[string]string, len(s.tags))
	for key, value := range s.tags {
		result[key] = value
	}
	return result, nil
}
func (s *icebergS3BackendStub) PutObjectTags(_ context.Context, _, _ string, values map[string]string) error {
	if s.unexpectedError != nil {
		return s.unexpectedError
	}
	s.tags = make(map[string]string, len(values))
	for key, value := range values {
		s.tags[key] = value
	}
	return nil
}
func (s *icebergS3BackendStub) DeleteObjectTags(context.Context, string, string) error {
	if s.unexpectedError != nil {
		return s.unexpectedError
	}
	s.tags = nil
	s.tagDeleteCalls++
	return nil
}
func (s *icebergS3BackendStub) ListMultipartParts(_ context.Context, _, _, _ string, marker, maxParts int) (minio.ListObjectPartsResult, error) {
	if s.unexpectedError != nil {
		return minio.ListObjectPartsResult{}, s.unexpectedError
	}
	available := make([]minio.ObjectPart, 0, len(s.list.ObjectParts))
	for _, part := range s.list.ObjectParts {
		if part.PartNumber > marker {
			available = append(available, part)
		}
	}
	truncated := len(available) > maxParts
	if truncated {
		available = available[:maxParts]
	}
	next := 0
	if truncated && len(available) > 0 {
		next = available[len(available)-1].PartNumber
	}
	return minio.ListObjectPartsResult{
		PartNumberMarker: marker, NextPartNumberMarker: next, MaxParts: maxParts,
		IsTruncated: truncated, ObjectParts: available,
	}, nil
}
func (s *icebergS3BackendStub) CompleteMultipartUpload(_ context.Context, _ string, _ string, _ string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	if s.unexpectedError != nil {
		return minio.UploadInfo{}, s.unexpectedError
	}
	s.completedParts = append([]minio.CompletePart(nil), parts...)
	return minio.UploadInfo{ETag: "complete-etag"}, nil
}
func (s *icebergS3BackendStub) AbortMultipartUpload(context.Context, string, string, string) error {
	s.abortCalls++
	return s.unexpectedError
}

func newIcebergS3TestServer(cfg config.Config, backend blob.Store) *Server {
	service := storage.New(nil, backend, "tenant-a")
	service.SetTenantLimits(cfg.TenantFileSizeLimit, cfg.TenantDeleteObjectsLimit)
	return &Server{config: cfg, service: service}
}

func TestIcebergS3HTTPObjectOperationsUsePhysicalBucket(t *testing.T) {
	backend := &icebergS3BackendStub{getBody: "payload"}
	server := newIcebergS3TestServer(config.Config{}, backend)

	put := httptest.NewRequest(http.MethodPut, "/s3/requested--table-s3/namespace/table/data.parquet", bytes.NewBufferString("payload"))
	putResponse := httptest.NewRecorder()
	server.handleIcebergS3(putResponse, put, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if putResponse.Code != http.StatusOK || putResponse.Header().Get("ETag") != `"put-etag"` {
		t.Fatalf("PUT response = %d %#v %q", putResponse.Code, putResponse.Header(), putResponse.Body.String())
	}
	if backend.putBucket != "physical--table-s3" || backend.putKey != "namespace/table/data.parquet" || backend.putBody != "payload" {
		t.Fatalf("PUT target = (%q, %q, %q)", backend.putBucket, backend.putKey, backend.putBody)
	}

	get := httptest.NewRequest(http.MethodGet, "/s3/requested--table-s3/namespace/table/data.parquet", nil)
	get.Header.Set("Range", "bytes=1-3")
	getResponse := httptest.NewRecorder()
	server.handleIcebergS3(getResponse, get, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if getResponse.Code != http.StatusPartialContent || getResponse.Body.String() != "ayl" {
		t.Fatalf("GET range response = %d %q", getResponse.Code, getResponse.Body.String())
	}
	if got := getResponse.Header().Get("x-amz-meta-source"); got != "iceberg" {
		t.Fatalf("GET metadata = %q", got)
	}

	head := httptest.NewRequest(http.MethodHead, "/s3/requested--table-s3/namespace/table/data.parquet", nil)
	headResponse := httptest.NewRecorder()
	server.handleIcebergS3(headResponse, head, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if headResponse.Code != http.StatusOK || headResponse.Body.Len() != 0 || headResponse.Header().Get("Content-Length") != "7" {
		t.Fatalf("HEAD response = %d %#v %q", headResponse.Code, headResponse.Header(), headResponse.Body.String())
	}
}

func TestIcebergS3HTTPPutObjectAcceptsEncodedTaggingHeader(t *testing.T) {
	backend := &icebergS3BackendStub{}
	server := newIcebergS3TestServer(config.Config{}, backend)
	request := httptest.NewRequest(http.MethodPut, "/s3/requested--table-s3/namespace/table/data.parquet", strings.NewReader("payload"))
	request.Header.Set("x-amz-tagging", "purpose=iceberg&path=a%2Fb")
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if response.Code != http.StatusOK || backend.tags["purpose"] != "iceberg" || backend.tags["path"] != "a/b" {
		t.Fatalf("tagged PUT = %d %q, tags=%#v", response.Code, response.Body.String(), backend.tags)
	}
}

func TestIcebergS3HTTPTenantLimitReturnsEntityTooLarge(t *testing.T) {
	limit := int64(3)
	backend := &icebergS3BackendStub{getBody: "four"}
	server := newIcebergS3TestServer(config.Config{TenantFileSizeLimit: &limit}, backend)

	put := httptest.NewRequest(http.MethodPut, "/s3/requested--table-s3/namespace/table/data.parquet", strings.NewReader("four"))
	putResponse := httptest.NewRecorder()
	server.handleIcebergS3(putResponse, put, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if putResponse.Code != http.StatusRequestEntityTooLarge || !strings.Contains(putResponse.Body.String(), "<Code>EntityTooLarge</Code>") || backend.putBody != "" {
		t.Fatalf("oversized PUT response = %d %q, backend body=%q", putResponse.Code, putResponse.Body.String(), backend.putBody)
	}

	copyRequest := httptest.NewRequest(http.MethodPut, "/s3/requested--table-s3/namespace/table/copy.parquet", nil)
	copyRequest.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.parquet")
	copyResponse := httptest.NewRecorder()
	server.handleIcebergS3(copyResponse, copyRequest, "requested--table-s3", "namespace/table/copy.parquet", "physical--table-s3")
	if copyResponse.Code != http.StatusRequestEntityTooLarge || !strings.Contains(copyResponse.Body.String(), "<Code>EntityTooLarge</Code>") {
		t.Fatalf("oversized CopyObject response = %d %q", copyResponse.Code, copyResponse.Body.String())
	}
}

func TestIcebergS3HTTPDeleteRequiresFeatureFlag(t *testing.T) {
	backend := &icebergS3BackendStub{}
	server := newIcebergS3TestServer(config.Config{}, backend)
	request := httptest.NewRequest(http.MethodDelete, "/s3/requested--table-s3/namespace/table/data.parquet", nil)
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if response.Code != http.StatusMethodNotAllowed || backend.deleteCalls != 0 {
		t.Fatalf("disabled DELETE = %d, calls=%d", response.Code, backend.deleteCalls)
	}

	server.config.IcebergS3DeleteEnabled = true
	response = httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if response.Code != http.StatusNoContent || backend.deleteCalls != 1 {
		t.Fatalf("enabled DELETE = %d, calls=%d", response.Code, backend.deleteCalls)
	}
}

func TestIcebergS3HTTPCopyObjectPreservesAndReplacesMetadataAndTags(t *testing.T) {
	const base = "/s3/requested--table-s3/namespace/table/"
	t.Run("COPY", func(t *testing.T) {
		backend := &icebergS3BackendStub{getBody: "copy payload", tags: map[string]string{"scope": "source"}}
		server := newIcebergS3TestServer(config.Config{}, backend)
		request := httptest.NewRequest(http.MethodPut, base+"destination.txt", nil)
		request.Header.Set("x-amz-copy-source", "/requested--table-s3/namespace/table/source.txt")
		request.Header.Set("x-amz-copy-source-if-match", `"get-etag"`)
		response := httptest.NewRecorder()
		server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/destination.txt", "physical--table-s3")

		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "<CopyObjectResult>") || !strings.Contains(response.Body.String(), `&#34;put-etag&#34;`) {
			t.Fatalf("copy response = %d %q", response.Code, response.Body.String())
		}
		if backend.putBody != "copy payload" || backend.putContentType != "text/plain" || backend.putCacheControl != "max-age=60" || backend.putMetadata["source"] != "iceberg" {
			t.Fatalf("copied object = body:%q type:%q cache:%q metadata:%#v", backend.putBody, backend.putContentType, backend.putCacheControl, backend.putMetadata)
		}
		if backend.tags["scope"] != "source" {
			t.Fatalf("copied tags = %#v", backend.tags)
		}
	})

	t.Run("REPLACE", func(t *testing.T) {
		backend := &icebergS3BackendStub{getBody: "copy payload", tags: map[string]string{"scope": "source"}}
		server := newIcebergS3TestServer(config.Config{}, backend)
		request := httptest.NewRequest(http.MethodPut, base+"replacement.txt", nil)
		request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
		request.Header.Set("x-amz-metadata-directive", "REPLACE")
		request.Header.Set("Content-Type", "application/parquet")
		request.Header.Set("Cache-Control", "no-cache")
		request.Header.Set("x-amz-meta-origin", "replacement")
		request.Header.Set("x-amz-tagging-directive", "REPLACE")
		request.Header.Set("x-amz-tagging", "scope=destination&encoded=a%2Fb")
		response := httptest.NewRecorder()
		server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/replacement.txt", "physical--table-s3")

		if response.Code != http.StatusOK {
			t.Fatalf("replace copy response = %d %q", response.Code, response.Body.String())
		}
		if backend.putContentType != "application/parquet" || backend.putCacheControl != "no-cache" || backend.putMetadata["origin"] != "replacement" || len(backend.putMetadata) != 1 {
			t.Fatalf("replacement metadata = type:%q cache:%q metadata:%#v", backend.putContentType, backend.putCacheControl, backend.putMetadata)
		}
		if backend.tags["scope"] != "destination" || backend.tags["encoded"] != "a/b" || len(backend.tags) != 2 {
			t.Fatalf("replacement tags = %#v", backend.tags)
		}
	})
}

func TestIcebergS3HTTPCopyObjectValidatesConditionsAndDirectives(t *testing.T) {
	backend := &icebergS3BackendStub{getBody: "payload", getModified: time.Unix(20, 0)}
	server := newIcebergS3TestServer(config.Config{}, backend)
	const target = "/s3/requested--table-s3/namespace/table/destination.txt"

	request := httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
	request.Header.Set("x-amz-copy-source-if-none-match", `"get-etag"`)
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/destination.txt", "physical--table-s3")
	if response.Code != http.StatusPreconditionFailed || !strings.Contains(response.Body.String(), "<Code>PreconditionFailed</Code>") || backend.putBody != "" {
		t.Fatalf("failed copy condition = %d %q, put body=%q", response.Code, response.Body.String(), backend.putBody)
	}

	request = httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
	request.Header.Set("x-amz-metadata-directive", "MERGE")
	response = httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/destination.txt", "physical--table-s3")
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "<Code>InvalidArgument</Code>") {
		t.Fatalf("invalid directive = %d %q", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt?versionId=1")
	response = httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/destination.txt", "physical--table-s3")
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "versionId") {
		t.Fatalf("versioned source = %d %q", response.Code, response.Body.String())
	}
}

func TestIcebergS3HTTPUploadPartCopyRangeAndErrors(t *testing.T) {
	backend := &icebergS3BackendStub{getBody: "iceberg-data", part: minio.ObjectPart{ETag: "copied-etag"}}
	server := newIcebergS3TestServer(config.Config{}, backend)
	const target = "/s3/requested--table-s3/namespace/table/multipart.txt?uploadId=upload-id&partNumber=2"

	request := httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
	request.Header.Set("x-amz-copy-source-range", "bytes=1-3")
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/multipart.txt", "physical--table-s3")
	if response.Code != http.StatusOK || backend.partBody != "ceb" || !strings.Contains(response.Body.String(), "<CopyPartResult>") || !strings.Contains(response.Body.String(), "copied-etag") {
		t.Fatalf("part copy = %d %q, body=%q", response.Code, response.Body.String(), backend.partBody)
	}

	request = httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
	request.Header.Set("x-amz-copy-source-range", "bytes=1-")
	response = httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/multipart.txt", "physical--table-s3")
	if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "<Code>InvalidArgument</Code>") {
		t.Fatalf("malformed range = %d %q", response.Code, response.Body.String())
	}

	request = httptest.NewRequest(http.MethodPut, target, nil)
	request.Header.Set("x-amz-copy-source", "requested--table-s3/namespace/table/source.txt")
	request.Header.Set("x-amz-copy-source-range", "bytes=1-99")
	response = httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/multipart.txt", "physical--table-s3")
	if response.Code != http.StatusRequestedRangeNotSatisfiable || !strings.Contains(response.Body.String(), "<Code>InvalidRange</Code>") {
		t.Fatalf("unsatisfiable range = %d %q", response.Code, response.Body.String())
	}
}

func TestIcebergS3HTTPObjectTaggingLifecycle(t *testing.T) {
	backend := &icebergS3BackendStub{tags: map[string]string{"z": "last", "a": "first"}}
	server := newIcebergS3TestServer(config.Config{}, backend)
	const target = "/s3/requested--table-s3/namespace/table/data.parquet?tagging"

	getResponse := httptest.NewRecorder()
	server.handleIcebergS3(getResponse, httptest.NewRequest(http.MethodGet, target, nil), "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if getResponse.Code != http.StatusOK || strings.Index(getResponse.Body.String(), "<Key>a</Key>") > strings.Index(getResponse.Body.String(), "<Key>z</Key>") {
		t.Fatalf("get tagging = %d %q", getResponse.Code, getResponse.Body.String())
	}

	putBody := `<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>purpose</Key><Value>iceberg</Value></Tag><Tag><Key>empty</Key><Value></Value></Tag></TagSet></Tagging>`
	putResponse := httptest.NewRecorder()
	server.handleIcebergS3(putResponse, httptest.NewRequest(http.MethodPut, target, strings.NewReader(putBody)), "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	emptyValue, hasEmptyValue := backend.tags["empty"]
	if putResponse.Code != http.StatusOK || backend.tags["purpose"] != "iceberg" || !hasEmptyValue || emptyValue != "" {
		t.Fatalf("put tagging = %d %q, tags=%#v", putResponse.Code, putResponse.Body.String(), backend.tags)
	}

	duplicate := `<Tagging><TagSet><Tag><Key>same</Key><Value>one</Value></Tag><Tag><Key>same</Key><Value>two</Value></Tag></TagSet></Tagging>`
	duplicateResponse := httptest.NewRecorder()
	server.handleIcebergS3(duplicateResponse, httptest.NewRequest(http.MethodPut, target, strings.NewReader(duplicate)), "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if duplicateResponse.Code != http.StatusBadRequest || !strings.Contains(duplicateResponse.Body.String(), "<Code>InvalidTag</Code>") {
		t.Fatalf("duplicate tagging = %d %q", duplicateResponse.Code, duplicateResponse.Body.String())
	}

	deleteResponse := httptest.NewRecorder()
	server.handleIcebergS3(deleteResponse, httptest.NewRequest(http.MethodDelete, target, nil), "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if deleteResponse.Code != http.StatusNoContent || backend.tagDeleteCalls != 1 || backend.tags != nil {
		t.Fatalf("delete tagging = %d, calls=%d tags=%#v", deleteResponse.Code, backend.tagDeleteCalls, backend.tags)
	}
}

func TestIcebergS3HTTPMultipartLifecycle(t *testing.T) {
	backend := &icebergS3BackendStub{
		createUploadID: "upload-id",
		part:           minio.ObjectPart{ETag: "part-etag"},
		list: minio.ListObjectPartsResult{
			NextPartNumberMarker: 2,
			MaxParts:             2,
			IsTruncated:          true,
			ObjectParts: []minio.ObjectPart{
				{PartNumber: 1, ETag: "etag-1", Size: 3, LastModified: time.Unix(30, 0)},
				{PartNumber: 2, ETag: "etag-2", Size: 4, LastModified: time.Unix(40, 0)},
				{PartNumber: 3, ETag: "etag-3", Size: 5, LastModified: time.Unix(50, 0)},
			},
		},
	}
	server := newIcebergS3TestServer(config.Config{}, backend)
	const base = "/s3/requested--table-s3/namespace/table/data.parquet"

	create := httptest.NewRequest(http.MethodPost, base+"?uploads", nil)
	createResponse := httptest.NewRecorder()
	server.handleIcebergS3(createResponse, create, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if createResponse.Code != http.StatusOK || !strings.Contains(createResponse.Body.String(), "<UploadId>upload-id</UploadId>") {
		t.Fatalf("create multipart = %d %q", createResponse.Code, createResponse.Body.String())
	}

	upload := httptest.NewRequest(http.MethodPut, base+"?uploadId=upload-id&partNumber=2", strings.NewReader("part"))
	uploadResponse := httptest.NewRecorder()
	server.handleIcebergS3(uploadResponse, upload, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if uploadResponse.Code != http.StatusOK || uploadResponse.Header().Get("ETag") != `"part-etag"` {
		t.Fatalf("upload part = %d %#v", uploadResponse.Code, uploadResponse.Header())
	}

	list := httptest.NewRequest(http.MethodGet, base+"?uploadId=upload-id&max-parts=2", nil)
	listResponse := httptest.NewRecorder()
	server.handleIcebergS3(listResponse, list, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if listResponse.Code != http.StatusOK || !strings.Contains(listResponse.Body.String(), "<PartNumber>2</PartNumber>") || !strings.Contains(listResponse.Body.String(), "<IsTruncated>true</IsTruncated>") {
		t.Fatalf("list parts = %d %q", listResponse.Code, listResponse.Body.String())
	}

	completeBody := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>etag-1</ETag></Part><Part><PartNumber>2</PartNumber><ETag>"etag-2"</ETag></Part></CompleteMultipartUpload>`
	complete := httptest.NewRequest(http.MethodPost, base+"?uploadId=upload-id", strings.NewReader(completeBody))
	completeResponse := httptest.NewRecorder()
	server.handleIcebergS3(completeResponse, complete, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if completeResponse.Code != http.StatusOK || !strings.Contains(completeResponse.Body.String(), "complete-etag") {
		t.Fatalf("complete multipart = %d %q", completeResponse.Code, completeResponse.Body.String())
	}
	if len(backend.completedParts) != 2 || backend.completedParts[0].PartNumber != 1 || backend.completedParts[1].PartNumber != 2 {
		t.Fatalf("completed parts = %#v", backend.completedParts)
	}

	abort := httptest.NewRequest(http.MethodDelete, base+"?uploadId=upload-id", nil)
	abortResponse := httptest.NewRecorder()
	server.handleIcebergS3(abortResponse, abort, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if abortResponse.Code != http.StatusNoContent || backend.abortCalls != 1 {
		t.Fatalf("abort multipart = %d, calls=%d", abortResponse.Code, backend.abortCalls)
	}
}

func TestIcebergS3HTTPMultipartInitiationValidatesAndBindsTags(t *testing.T) {
	backend := &icebergS3BackendStub{createUploadID: "tagged-upload"}
	server := newIcebergS3TestServer(config.Config{}, backend)
	request := httptest.NewRequest(http.MethodPost, "/s3/requested--table-s3/namespace/table/data.parquet?uploads", nil)
	request.Header.Set("x-amz-tagging", "purpose=iceberg&path=a%2Fb")
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if response.Code != http.StatusOK || backend.createCalls != 1 || backend.createTags["purpose"] != "iceberg" || backend.createTags["path"] != "a/b" {
		t.Fatalf("tagged initiation = %d %q, calls=%d tags=%#v", response.Code, response.Body.String(), backend.createCalls, backend.createTags)
	}

	invalid := httptest.NewRequest(http.MethodPost, "/s3/requested--table-s3/namespace/table/data.parquet?uploads", nil)
	invalid.Header.Set("x-amz-tagging", "same=one&same=two")
	invalidResponse := httptest.NewRecorder()
	server.handleIcebergS3(invalidResponse, invalid, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if invalidResponse.Code != http.StatusBadRequest || !strings.Contains(invalidResponse.Body.String(), "<Code>InvalidTag</Code>") || backend.createCalls != 1 {
		t.Fatalf("invalid tagged initiation = %d %q, calls=%d", invalidResponse.Code, invalidResponse.Body.String(), backend.createCalls)
	}

	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	unsupportedServer := newIcebergS3TestServer(config.Config{}, fileStore)
	unsupported := httptest.NewRequest(http.MethodPost, "/s3/requested--table-s3/namespace/table/data.parquet?uploads", nil)
	unsupported.Header.Set("x-amz-tagging", "purpose=iceberg")
	unsupportedResponse := httptest.NewRecorder()
	unsupportedServer.handleIcebergS3(unsupportedResponse, unsupported, "requested--table-s3", "namespace/table/data.parquet", "physical--table-s3")
	if unsupportedResponse.Code != http.StatusNotImplemented || !strings.Contains(unsupportedResponse.Body.String(), "<Code>NotImplemented</Code>") {
		t.Fatalf("unsupported tagged initiation = %d %q", unsupportedResponse.Code, unsupportedResponse.Body.String())
	}
}

func TestIcebergS3HTTPCompleteRejectsInvalidParts(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		wantCode string
	}{
		{name: "missing etag", body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber></Part></CompleteMultipartUpload>`, wantCode: "MalformedXML"},
		{name: "part too large", body: `<CompleteMultipartUpload><Part><PartNumber>10001</PartNumber><ETag>etag</ETag></Part></CompleteMultipartUpload>`, wantCode: "InvalidRequest"},
		{name: "duplicate part", body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part><Part><PartNumber>1</PartNumber><ETag>b</ETag></Part></CompleteMultipartUpload>`, wantCode: "InvalidPartOrder"},
		{name: "out of order", body: `<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>b</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`, wantCode: "InvalidPartOrder"},
		{name: "wrong root", body: `<NotCompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></NotCompleteMultipartUpload>`, wantCode: "MalformedXML"},
		{name: "unknown root element", body: `<CompleteMultipartUpload><Unknown/><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`, wantCode: "MalformedXML"},
		{name: "unknown part element", body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag><Unknown/></Part></CompleteMultipartUpload>`, wantCode: "MalformedXML"},
		{name: "duplicate part number element", body: `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><PartNumber>2</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`, wantCode: "MalformedXML"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend := &icebergS3BackendStub{}
			server := newIcebergS3TestServer(config.Config{}, backend)
			request := httptest.NewRequest(http.MethodPost, "/s3/requested--table-s3/namespace/table/data?uploadId=upload-id", strings.NewReader(tt.body))
			response := httptest.NewRecorder()
			server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data", "physical--table-s3")
			if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "<Code>"+tt.wantCode+"</Code>") || len(backend.completedParts) != 0 {
				t.Fatalf("complete response = %d %q; backend parts=%#v", response.Code, response.Body.String(), backend.completedParts)
			}
		})
	}
}

func TestIcebergS3HTTPCompleteBodyLimitReturnsEntityTooLarge(t *testing.T) {
	backend := &icebergS3BackendStub{}
	server := newIcebergS3TestServer(config.Config{}, backend)
	request := httptest.NewRequest(http.MethodPost, "/s3/requested--table-s3/namespace/table/data?uploadId=upload-id", icebergS3ErrorReader{err: &http.MaxBytesError{Limit: maxIcebergS3CompleteBody}})
	response := httptest.NewRecorder()
	server.handleIcebergS3(response, request, "requested--table-s3", "namespace/table/data", "physical--table-s3")
	if response.Code != http.StatusRequestEntityTooLarge || !strings.Contains(response.Body.String(), "<Code>EntityTooLarge</Code>") || len(backend.completedParts) != 0 {
		t.Fatalf("complete response = %d %q; backend parts=%#v", response.Code, response.Body.String(), backend.completedParts)
	}

	if _, err := decodeS3CompleteMultipartParts(icebergS3ErrorReader{err: &http.MaxBytesError{Limit: maxIcebergS3CompleteBody}}); !isRequestBodyTooLarge(err) {
		t.Fatalf("ordinary complete decoder error = %v, want MaxBytesError", err)
	}
}

func TestOrdinaryS3CompleteDecoderSharesStrictMultipartContract(t *testing.T) {
	outOfOrder := `<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>b</ETag></Part><Part><PartNumber>1</PartNumber><ETag>a</ETag></Part></CompleteMultipartUpload>`
	if _, err := decodeS3CompleteMultipartParts(strings.NewReader(outOfOrder)); !errors.Is(err, storage.ErrInvalidPartOrder) {
		t.Fatalf("out-of-order decoder error = %v, want ErrInvalidPartOrder", err)
	}

	unknownElement := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>a</ETag><Unknown/></Part></CompleteMultipartUpload>`
	if _, err := decodeS3CompleteMultipartParts(strings.NewReader(unknownElement)); err == nil || errors.Is(err, storage.ErrInvalidPartOrder) {
		t.Fatalf("unknown-element decoder error = %v, want structural XML error", err)
	}
}

func TestS3ProtocolCanBeDisabledAndDoesNotUseBackendCredentials(t *testing.T) {
	backend := &icebergS3BackendStub{}
	service := storage.New(nil, backend, "default")

	disabled := New(config.Config{S3ProtocolEnabled: false}, service)
	disabledResponse := httptest.NewRecorder()
	disabled.Handler().ServeHTTP(disabledResponse, httptest.NewRequest(http.MethodGet, "/s3", nil))
	if disabledResponse.Code != http.StatusNotFound {
		t.Fatalf("disabled S3 status = %d, want 404", disabledResponse.Code)
	}

	server := New(config.Config{
		S3ProtocolEnabled:  true,
		AWSAccessKeyID:     "backend-access",
		AWSSecretAccessKey: "backend-secret",
	}, service)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/s3", nil))
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("missing protocol credentials response = %d %q", response.Code, response.Body.String())
	}
}

func TestIcebergS3ResolutionRunsOnlyAfterSigV4Verification(t *testing.T) {
	server := newIcebergS3TestServer(config.Config{
		S3ProtocolAccessKeyID:     "protocol-access",
		S3ProtocolAccessKeySecret: "protocol-secret",
	}, &icebergS3BackendStub{})
	// An empty Iceberg service would fail resolution. The unsigned request must
	// be rejected first, proving metastore lookups never precede authentication.
	server.iceberg = &iceberg.Service{}
	response := httptest.NewRecorder()
	server.handleS3(response, httptest.NewRequest(http.MethodGet, "/s3/warehouse--table-s3/namespace/table/data", nil))
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "<Code>SignatureDoesNotMatch</Code>") {
		t.Fatalf("unsigned Iceberg candidate response = %d %q", response.Code, response.Body.String())
	}
}

func TestIcebergS3FullPathInvalidCandidateFallsBackToOrdinaryRoute(t *testing.T) {
	cfg := config.Config{
		S3ProtocolAccessKeyID:        "protocol-access",
		S3ProtocolAccessKeySecret:    "protocol-secret",
		IcebergBucketDetectionSuffix: "--table-s3",
		IcebergBucketDetectionMode:   config.IcebergBucketDetectionModeFullPath,
	}
	server := newIcebergS3TestServer(cfg, &icebergS3BackendStub{})
	server.iceberg = iceberg.New(nil, cfg)
	for _, target := range []string{
		"http://storage.example/s3/warehouse--table-s3/namespace",
		"http://storage.example/s3/warehouse--table-s3/namespace//data",
		"http://storage.example/s3/warehouse--table-s3/namespace/table/../other",
	} {
		t.Run(target, func(t *testing.T) {
			request := signedS3HeaderRequest(t, http.MethodPatch, target, "protocol-access", "protocol-secret", "")
			response := httptest.NewRecorder()
			server.handleS3(response, request)
			if response.Code != http.StatusMethodNotAllowed {
				t.Fatalf("invalid FULL_PATH candidate status = %d, body=%q; want ordinary route 405", response.Code, response.Body.String())
			}
		})
	}
}

func TestS3ProtocolAcceptsTenantJWTTemporaryCredentials(t *testing.T) {
	const (
		tenantID = "tenant-a"
		anonKey  = "tenant-anon-key"
		jwtKey   = "tenant-jwt-secret"
	)
	token, err := auth.MintRoleToken(jwtKey, "authenticated")
	if err != nil {
		t.Fatal(err)
	}
	server := newIcebergS3TestServer(config.Config{TenantID: tenantID, AnonKey: anonKey, JWTSecret: jwtKey}, &icebergS3BackendStub{})

	sign := func(t *testing.T, accessKey, secret, sessionToken string) *http.Request {
		t.Helper()
		request := httptest.NewRequest(http.MethodPatch, "http://storage.example/s3/bucket/key", nil)
		request.Header.Set("X-Amz-Content-Sha256", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
		err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{
			AccessKeyID:     accessKey,
			SecretAccessKey: secret,
			SessionToken:    sessionToken,
		}, request, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "s3", "us-east-1", time.Now().UTC())
		if err != nil {
			t.Fatal(err)
		}
		return request
	}

	validResponse := httptest.NewRecorder()
	server.handleS3(validResponse, sign(t, tenantID, anonKey, token))
	if validResponse.Code != http.StatusMethodNotAllowed {
		t.Fatalf("valid temporary credentials status = %d, body=%q", validResponse.Code, validResponse.Body.String())
	}

	invalidJWTResponse := httptest.NewRecorder()
	server.handleS3(invalidJWTResponse, sign(t, tenantID, anonKey, "not-a-jwt"))
	if invalidJWTResponse.Code != http.StatusForbidden || !strings.Contains(invalidJWTResponse.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("invalid JWT response = %d %q", invalidJWTResponse.Code, invalidJWTResponse.Body.String())
	}

	wrongTenantResponse := httptest.NewRecorder()
	server.handleS3(wrongTenantResponse, sign(t, "tenant-b", anonKey, token))
	if wrongTenantResponse.Code != http.StatusForbidden || !strings.Contains(wrongTenantResponse.Body.String(), "<Code>SignatureDoesNotMatch</Code>") {
		t.Fatalf("wrong tenant response = %d %q", wrongTenantResponse.Code, wrongTenantResponse.Body.String())
	}
}

func TestS3PresignedPostVerifiesPolicyAgainstURLBucket(t *testing.T) {
	const (
		tenantID = "tenant-a"
		anonKey  = "tenant-anon-key"
	)
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	credential := tenantID + "/" + shortDate + "/us-east-1/s3/aws4_request"
	sessionToken := "not-a-valid-jwt"
	document := map[string]any{
		"expiration": now.Add(5 * time.Minute).Format(time.RFC3339),
		"conditions": []any{
			map[string]any{"bucket": "signed-bucket"},
			map[string]any{"key": "namespace/table/data.parquet"},
			map[string]any{"x-amz-algorithm": "AWS4-HMAC-SHA256"},
			map[string]any{"x-amz-credential": credential},
			map[string]any{"x-amz-date": date},
			map[string]any{"x-amz-security-token": sessionToken},
			[]any{"content-length-range", 1, 10},
		},
	}
	rawPolicy, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	policy := base64.StdEncoding.EncodeToString(rawPolicy)
	signingKey := testS3HMAC([]byte("AWS4"+anonKey), shortDate)
	signingKey = testS3HMAC(signingKey, "us-east-1")
	signingKey = testS3HMAC(signingKey, "s3")
	signingKey = testS3HMAC(signingKey, "aws4_request")
	signature := hex.EncodeToString(testS3HMAC(signingKey, policy))
	fields := map[string]string{
		"key":                  "namespace/table/data.parquet",
		"policy":               policy,
		"x-amz-algorithm":      "AWS4-HMAC-SHA256",
		"x-amz-credential":     credential,
		"x-amz-date":           date,
		"x-amz-security-token": sessionToken,
		"x-amz-signature":      signature,
	}

	request := icebergPostPolicyRequest(t, "/s3/signed-bucket", fields, "x")
	server := newIcebergS3TestServer(config.Config{TenantID: tenantID, AnonKey: anonKey, JWTSecret: "jwt-secret"}, &icebergS3BackendStub{})
	response := httptest.NewRecorder()
	server.handleS3PresignedPost(response, request)
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("signed URL bucket policy response = %d %q", response.Code, response.Body.String())
	}

	tamperedRequest := icebergPostPolicyRequest(t, "/s3/other-bucket", fields, "x")
	tamperedResponse := httptest.NewRecorder()
	server.handleS3PresignedPost(tamperedResponse, tamperedRequest)
	if tamperedResponse.Code != http.StatusForbidden || !strings.Contains(tamperedResponse.Body.String(), "<Code>SignatureDoesNotMatch</Code>") {
		t.Fatalf("tampered URL bucket response = %d %q", tamperedResponse.Code, tamperedResponse.Body.String())
	}
}

func icebergPostPolicyRequest(t *testing.T, target string, fields map[string]string, file string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for name, value := range fields {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	part, err := writer.CreateFormFile("file", "data.parquet")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, file); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, target, &body)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	return request
}

func testS3HMAC(key []byte, value string) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = io.WriteString(mac, value)
	return mac.Sum(nil)
}

func signedS3HeaderRequest(t *testing.T, method, target, accessKey, secret, sessionToken string) *http.Request {
	t.Helper()
	request := httptest.NewRequest(method, target, nil)
	const emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	request.Header.Set("X-Amz-Content-Sha256", emptyPayloadHash)
	if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secret,
		SessionToken:    sessionToken,
	}, request, emptyPayloadHash, "s3", "us-east-1", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	return request
}
