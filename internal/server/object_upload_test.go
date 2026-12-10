package server

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseObjectUploadRequestRawDefaultsAndMetadata(t *testing.T) {
	metadata := base64.StdEncoding.EncodeToString([]byte(`{"owner":"alice"}`))
	request := httptest.NewRequest("POST", "/object/bucket/key", strings.NewReader("abc"))
	request.Header.Set("x-metadata", metadata)
	response := httptest.NewRecorder()

	upload, err := parseObjectUploadRequest(response, request, 3)
	if err != nil {
		t.Fatalf("parse raw upload: %v", err)
	}
	defer upload.Close()
	raw, err := io.ReadAll(upload.Body)
	if err != nil {
		t.Fatalf("read raw upload: %v", err)
	}
	if string(raw) != "abc" || upload.Size != 3 || upload.ContentType != "application/octet-stream" || upload.CacheControl != "no-cache" {
		t.Fatalf("unexpected raw upload: bytes=%q size=%d contentType=%q cacheControl=%q", raw, upload.Size, upload.ContentType, upload.CacheControl)
	}
	if upload.UserMetadata["owner"] != "alice" {
		t.Fatalf("unexpected metadata: %#v", upload.UserMetadata)
	}
}

func TestParseObjectUploadRequestMultipartFieldsAfterFile(t *testing.T) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	file, err := writer.CreateFormFile("file", "object.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"cacheControl": "60",
		"contentType":  "text/custom",
		"metadata":     `{"owner":"alice","count":2}`,
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest("POST", "/object/bucket/key", bytes.NewReader(body.Bytes()))
	request.Header.Set("Content-Type", writer.FormDataContentType())
	upload, err := parseObjectUploadRequest(httptest.NewRecorder(), request, 3)
	if err != nil {
		t.Fatalf("parse multipart upload: %v", err)
	}
	path := upload.temporary
	raw, readErr := io.ReadAll(upload.Body)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if string(raw) != "abc" || upload.Size != 3 || upload.ContentType != "text/custom" || upload.CacheControl != "max-age=60" {
		t.Fatalf("unexpected multipart upload: bytes=%q size=%d contentType=%q cacheControl=%q", raw, upload.Size, upload.ContentType, upload.CacheControl)
	}
	if upload.UserMetadata["owner"] != "alice" || upload.UserMetadata["count"] != float64(2) {
		t.Fatalf("unexpected metadata: %#v", upload.UserMetadata)
	}
	if err := upload.Close(); err != nil {
		t.Fatalf("close upload: %v", err)
	}
	if _, err := io.ReadAll(upload.Body); err == nil {
		t.Fatal("expected closed temporary upload body")
	}
	if path == "" {
		t.Fatal("expected a temporary path")
	}
}

func TestParseObjectUploadRequestMultipartUnnamedFilePart(t *testing.T) {
	// The shape storage-js sends for a Blob/File: fields first, then the file in a part with an
	// empty field name.
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	if err := writer.WriteField("cacheControl", "3600"); err != nil {
		t.Fatal(err)
	}
	file, err := writer.CreateFormFile("", "blob")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest("POST", "/object/bucket/key", bytes.NewReader(body.Bytes()))
	request.Header.Set("Content-Type", writer.FormDataContentType())
	upload, err := parseObjectUploadRequest(httptest.NewRecorder(), request, 3)
	if err != nil {
		t.Fatalf("parse multipart upload: %v", err)
	}
	defer upload.Close()
	raw, err := io.ReadAll(upload.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "abc" || upload.Size != 3 || upload.CacheControl != "max-age=3600" {
		t.Fatalf("unexpected multipart upload: bytes=%q size=%d cacheControl=%q", raw, upload.Size, upload.CacheControl)
	}
}

func TestParseObjectUploadRequestMultipartRejectsMissingAndOversizeFile(t *testing.T) {
	t.Run("missing file", func(t *testing.T) {
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		if err := writer.WriteField("metadata", `{}`); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest("POST", "/", &body)
		request.Header.Set("Content-Type", writer.FormDataContentType())
		_, err := parseObjectUploadRequest(httptest.NewRecorder(), request, 10)
		if !errors.Is(err, errMultipartNoFile) {
			t.Fatalf("error = %v", err)
		}
	})

	t.Run("oversize", func(t *testing.T) {
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		file, err := writer.CreateFormFile("file", "large.bin")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.Write([]byte("abcd")); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest("POST", "/", &body)
		request.Header.Set("Content-Type", writer.FormDataContentType())
		_, err = parseObjectUploadRequest(httptest.NewRecorder(), request, 3)
		if !errors.Is(err, errMultipartTooLarge) {
			t.Fatalf("error = %v", err)
		}
	})
}

func TestSaturatingAdd(t *testing.T) {
	if got := saturatingAdd(-1, 10); got != -1 {
		t.Fatalf("unbounded = %d", got)
	}
	maxInt64 := int64(^uint64(0) >> 1)
	if got := saturatingAdd(maxInt64-1, 10); got != maxInt64 {
		t.Fatalf("saturated = %d", got)
	}
}
