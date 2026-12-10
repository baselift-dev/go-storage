package storage

import (
	"bytes"
	"io"
	"strings"
)

const emptyFolderPlaceholder = ".emptyFolderPlaceholder"

// IsEmptyFolderPlaceholder reports whether a logical object name uses the
// marker reserved by native Storage for an empty S3 directory object.
func IsEmptyFolderPlaceholder(name string) bool {
	return strings.HasSuffix(name, emptyFolderPlaceholder)
}

// NormalizeS3DirectoryPlaceholder reproduces native PutObject behavior. Only
// a known zero-byte object whose key ends in a slash is rewritten; streamed
// requests with an unknown length and non-empty directory objects retain their
// original key and follow the backend's normal validation.
func NormalizeS3DirectoryPlaceholder(name string, contentLength int64) string {
	if contentLength == 0 && strings.HasSuffix(name, "/") {
		return name + emptyFolderPlaceholder
	}
	return name
}

// enforceEmptyFolderBody verifies the reserved marker before any backend
// write. The size declaration alone is insufficient for in-process callers or
// unknown-length streams, so inspect at most one byte and replace a verified
// empty reader with a replayable empty reader.
func enforceEmptyFolderBody(name string, body io.Reader, size int64) (io.Reader, error) {
	if !IsEmptyFolderPlaceholder(name) {
		return body, nil
	}
	if size > 0 {
		return nil, ErrSize
	}
	if body == nil {
		return bytes.NewReader(nil), nil
	}
	probe, err := io.ReadAll(io.LimitReader(body, 1))
	if err != nil {
		return nil, err
	}
	if len(probe) != 0 {
		return nil, ErrSize
	}
	return bytes.NewReader(nil), nil
}
