package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
)

const (
	maxMultipartMetadataSize = int64(1 << 20)
	maxMultipartFieldBytes   = int64(2 << 20)
	maxMultipartParts        = 64
	maxMultipartOverhead     = int64(3 << 20)
)

var (
	errMultipartNoFile       = errors.New("multipart upload does not contain a file field")
	errMultipartTooLarge     = errors.New("multipart upload exceeds the configured size limit")
	errMultipartFieldsTooBig = errors.New("multipart upload fields exceed the configured size limit")
)

// objectUploadPayload is the normalized REST upload consumed by storage.Service.
// Multipart bodies are spooled to a private temporary file so fields are
// honored regardless of whether a client serializes them before or after the
// file part. Close must be called after UploadWithUserMetadata returns.
type objectUploadPayload struct {
	Body         io.ReadCloser
	Size         int64
	ContentType  string
	CacheControl string
	UserMetadata map[string]any
	RobotsTag    string
	temporary    string
}

func (p *objectUploadPayload) Close() error {
	if p == nil {
		return nil
	}
	var closeErr error
	if p.Body != nil {
		closeErr = p.Body.Close()
	}
	if p.temporary != "" {
		if err := os.Remove(p.temporary); err != nil && !errors.Is(err, os.ErrNotExist) && closeErr == nil {
			closeErr = err
		}
		p.temporary = ""
	}
	return closeErr
}

func parseObjectUploadRequest(w http.ResponseWriter, r *http.Request, fileLimit int64) (*objectUploadPayload, error) {
	robotsTag := strings.TrimSpace(r.Header.Get("X-Robots-Tag"))
	if robotsTag != "" && !validateRobotsTag(robotsTag) {
		return nil, errInvalidRobotsTag
	}
	mediaType, params, mediaErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mediaErr == nil && strings.EqualFold(mediaType, "multipart/form-data") {
		boundary := params["boundary"]
		if boundary == "" {
			return nil, fmt.Errorf("multipart boundary is required")
		}
		payload, err := parseMultipartObjectUpload(w, r, boundary, fileLimit)
		if payload != nil {
			payload.RobotsTag = robotsTag
		}
		return payload, err
	}
	if mediaErr != nil && strings.HasPrefix(strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type"))), "multipart/form-data") {
		return nil, fmt.Errorf("invalid multipart content type: %w", mediaErr)
	}

	metadata, err := parseObjectMetadata(r.Header.Get("x-metadata"))
	if err != nil {
		return nil, fmt.Errorf("invalid x-metadata header: %w", err)
	}
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	cacheControl := r.Header.Get("Cache-Control")
	if cacheControl == "" {
		cacheControl = "no-cache"
	}
	body := r.Body
	if fileLimit >= 0 {
		body = http.MaxBytesReader(w, body, fileLimit)
	}
	return &objectUploadPayload{
		Body:         body,
		Size:         r.ContentLength,
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
		RobotsTag:    robotsTag,
	}, nil
}

func parseMultipartObjectUpload(w http.ResponseWriter, r *http.Request, boundary string, fileLimit int64) (_ *objectUploadPayload, resultErr error) {
	requestLimit := saturatingAdd(fileLimit, maxMultipartOverhead)
	body := r.Body
	if requestLimit >= 0 {
		body = http.MaxBytesReader(w, body, requestLimit)
	}
	reader := multipart.NewReader(body, boundary)

	temp, err := os.CreateTemp("", "go-storage-object-upload-*")
	if err != nil {
		return nil, fmt.Errorf("create multipart upload staging file: %w", err)
	}
	path := temp.Name()
	defer func() {
		if resultErr != nil {
			_ = temp.Close()
			_ = os.Remove(path)
		}
	}()

	fields := make(map[string]string)
	var fieldBytes int64
	var fileSize int64
	fileFound := false
	fileContentType := ""
	for partNumber := 0; ; partNumber++ {
		if partNumber >= maxMultipartParts {
			return nil, fmt.Errorf("multipart upload contains too many parts")
		}
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				return nil, errMultipartTooLarge
			}
			return nil, fmt.Errorf("read multipart upload: %w", err)
		}

		name := part.FormName()
		// Native Storage takes the first part that carries a filename, whatever its field
		// name: supabase-js uploads a Blob/File as an unnamed part (name=""; filename="blob").
		if name == "file" || part.FileName() != "" {
			if fileFound {
				_ = part.Close()
				return nil, fmt.Errorf("multipart upload contains more than one file field")
			}
			fileFound = true
			fileContentType = part.Header.Get("Content-Type")
			limit := fileLimit
			var source io.Reader = part
			if limit >= 0 && limit < int64(^uint64(0)>>1) {
				source = io.LimitReader(part, limit+1)
			}
			written, copyErr := io.Copy(temp, source)
			_ = part.Close()
			if copyErr != nil {
				return nil, fmt.Errorf("read multipart file: %w", copyErr)
			}
			if limit >= 0 && written > limit {
				return nil, errMultipartTooLarge
			}
			fileSize = written
			continue
		}

		remaining := maxMultipartFieldBytes - fieldBytes
		if remaining < 0 {
			_ = part.Close()
			return nil, errMultipartFieldsTooBig
		}
		value, readErr := io.ReadAll(io.LimitReader(part, remaining+1))
		_ = part.Close()
		if readErr != nil {
			return nil, fmt.Errorf("read multipart field %q: %w", name, readErr)
		}
		fieldBytes += int64(len(value))
		if fieldBytes > maxMultipartFieldBytes {
			return nil, errMultipartFieldsTooBig
		}
		if name != "" {
			fields[name] = string(value)
		}
	}
	if !fileFound {
		return nil, errMultipartNoFile
	}
	if _, err := temp.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("rewind multipart upload staging file: %w", err)
	}

	contentType := fields["contentType"]
	if contentType == "" {
		contentType = fileContentType
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	cacheControl := "no-cache"
	if cacheTime := fields["cacheControl"]; cacheTime != "" {
		cacheControl = "max-age=" + cacheTime
	}
	metadataRaw := fields["metadata"]
	if metadataRaw == "" {
		metadataRaw = fields["userMetadata"]
	}
	var metadata map[string]any
	if metadataRaw != "" {
		if int64(len(metadataRaw)) > maxMultipartMetadataSize {
			return nil, errMultipartFieldsTooBig
		}
		// Native Storage intentionally ignores malformed custom JSON.
		_ = json.Unmarshal([]byte(metadataRaw), &metadata)
	}
	return &objectUploadPayload{
		Body:         temp,
		Size:         fileSize,
		ContentType:  contentType,
		CacheControl: cacheControl,
		UserMetadata: metadata,
		temporary:    path,
	}, nil
}

func saturatingAdd(value, delta int64) int64 {
	if value < 0 {
		return -1
	}
	maxInt64 := int64(^uint64(0) >> 1)
	if value > maxInt64-delta {
		return maxInt64
	}
	return value + delta
}

func (s *Server) objectUploadError(w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	switch {
	case errors.Is(err, errMultipartTooLarge), errors.Is(err, errMultipartFieldsTooBig), isRequestBodyTooLarge(err):
		s.writeError(w, http.StatusBadRequest, "413", "Payload too large", "The object exceeded the maximum allowed size")
	case errors.Is(err, errMultipartNoFile):
		s.writeError(w, http.StatusBadRequest, "400", "NoContentProvided", "No content provided")
	case strings.Contains(err.Error(), "x-metadata"):
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", "Invalid x-metadata header")
	case errors.Is(err, errInvalidRobotsTag):
		s.writeError(w, http.StatusBadRequest, "400", "invalid_x_robots_tag", "Invalid X-Robots-Tag header")
	default:
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
	}
	return true
}
