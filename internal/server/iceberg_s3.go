package server

import (
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	miniotags "github.com/minio/minio-go/v7/pkg/tags"
	"github.com/zhangjunzhao/go-storage/internal/s3auth"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

const (
	maxIcebergS3CompleteBody = 1 << 20
	maxIcebergS3TaggingBody  = 256 << 10
	maxIcebergS3ObjectBody   = int64(5 << 30)
)

var errIcebergS3CopySourceNotFound = errors.New("Iceberg S3 copy source was not found")

func (s *Server) handleIcebergS3(w http.ResponseWriter, r *http.Request, requestedBucket, key, physicalBucket string) {
	query := r.URL.Query()
	if query.Has("uploads") {
		if r.Method != http.MethodPost {
			s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
			return
		}
		objectTags, hasTags, err := icebergS3TagsFromHeader(r.Header)
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidTag", err.Error(), key)
			return
		}
		var uploadID string
		if hasTags {
			uploadID, err = s.service.CreateIcebergS3MultipartWithTags(r.Context(), physicalBucket, key, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), s3UserMetadata(r), objectTags)
		} else {
			uploadID, err = s.service.CreateIcebergS3Multipart(r.Context(), physicalBucket, key, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), s3UserMetadata(r))
		}
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		s.writeS3XML(w, http.StatusOK, icebergInitiateMultipartResult{
			Bucket:   requestedBucket,
			Key:      key,
			UploadID: uploadID,
		})
		return
	}

	if query.Has("uploadId") {
		uploadID := query.Get("uploadId")
		if uploadID == "" {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", "uploadId is required.", key)
			return
		}
		s.handleIcebergS3Multipart(w, r, requestedBucket, key, physicalBucket, uploadID)
		return
	}

	if query.Has("tagging") {
		s.handleIcebergS3ObjectTagging(w, r, key, physicalBucket)
		return
	}

	if r.Header.Get("x-amz-copy-source") != "" {
		if r.Method != http.MethodPut {
			s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
			return
		}
		s.handleIcebergS3CopyObject(w, r, requestedBucket, key, physicalBucket)
		return
	}

	switch r.Method {
	case http.MethodPut:
		objectTags, hasTags, err := icebergS3TagsFromHeader(r.Header)
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidTag", err.Error(), key)
			return
		}
		key = storage.NormalizeS3DirectoryPlaceholder(key, r.ContentLength)
		body := http.MaxBytesReader(w, r.Body, s.icebergS3UploadBodyLimit())
		var object storage.IcebergS3Object
		if hasTags {
			object, err = s.service.PutIcebergS3ObjectWithTags(r.Context(), physicalBucket, key, body, r.ContentLength, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), s3UserMetadata(r), objectTags)
		} else {
			object, err = s.service.PutIcebergS3Object(r.Context(), physicalBucket, key, body, r.ContentLength, r.Header.Get("Content-Type"), r.Header.Get("Cache-Control"), s3UserMetadata(r))
		}
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		if object.ETag != "" {
			w.Header().Set("ETag", `"`+object.ETag+`"`)
			w.Header().Set("Access-Control-Expose-Headers", "ETag")
		}
		w.WriteHeader(http.StatusOK)
	case http.MethodGet, http.MethodHead:
		s.writeIcebergS3Object(w, r, physicalBucket, key)
	case http.MethodDelete:
		if !s.config.IcebergS3DeleteEnabled {
			s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Iceberg S3 object deletion is disabled.", key)
			return
		}
		if err := s.service.DeleteIcebergS3Object(r.Context(), physicalBucket, key); err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
	}
}

func (s *Server) writeIcebergS3Object(w http.ResponseWriter, r *http.Request, physicalBucket, key string) {
	object, body, err := s.service.GetIcebergS3Object(r.Context(), physicalBucket, key)
	if err != nil {
		s.writeIcebergS3ServiceError(w, err, key)
		return
	}
	defer body.Close()

	if object.ETag != "" {
		w.Header().Set("ETag", `"`+object.ETag+`"`)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(object.Size, 10))
	if !object.LastModified.IsZero() {
		w.Header().Set("Last-Modified", object.LastModified.UTC().Format(http.TimeFormat))
	}
	if object.CacheControl != "" {
		w.Header().Set("Cache-Control", object.CacheControl)
	}
	if object.ContentType != "" {
		w.Header().Set("Content-Type", object.ContentType)
	}
	for name, value := range object.Metadata {
		name = strings.ToLower(strings.TrimSpace(name))
		name = strings.TrimPrefix(name, "x-amz-meta-")
		if name != "" {
			w.Header().Set("x-amz-meta-"+name, value)
		}
	}
	applyS3ResponseOverrides(w.Header(), r)

	if object.ETag != "" && r.Header.Get("If-None-Match") == `"`+object.ETag+`"` {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if modified := r.Header.Get("If-Modified-Since"); modified != "" && !object.LastModified.IsZero() {
		if when, parseErr := http.ParseTime(modified); parseErr == nil && !object.LastModified.After(when) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	start, end, ranged, rangeErr := parseS3ByteRange(r.Header.Get("Range"), object.Size)
	if rangeErr != nil {
		w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(object.Size, 10))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if !ranged {
		_, _ = io.Copy(w, body)
		return
	}
	_ = body.Close()
	_, rangeBody, err := s.service.GetIcebergS3ObjectRange(r.Context(), physicalBucket, key, start, end)
	if err != nil {
		s.writeIcebergS3ServiceError(w, err, key)
		return
	}
	body = rangeBody
	defer rangeBody.Close()
	length := end - start + 1
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, object.Size))
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = io.Copy(w, body)
}

func (s *Server) handleIcebergS3Multipart(w http.ResponseWriter, r *http.Request, requestedBucket, key, physicalBucket, uploadID string) {
	switch r.Method {
	case http.MethodPut:
		if r.Header.Get("x-amz-copy-source") != "" {
			s.handleIcebergS3UploadPartCopy(w, r, requestedBucket, key, physicalBucket, uploadID)
			return
		}
		number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
		if err != nil || number < 1 || number > 10000 {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidPart", "partNumber must be between 1 and 10000.", key)
			return
		}
		part, err := s.service.PutIcebergS3MultipartPart(r.Context(), physicalBucket, key, uploadID, number, http.MaxBytesReader(w, r.Body, s.icebergS3UploadBodyLimit()), r.ContentLength)
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		w.Header().Set("ETag", `"`+part.ETag+`"`)
		w.Header().Set("Access-Control-Expose-Headers", "ETag")
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		marker, maxParts, err := icebergListPartsParameters(r)
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error(), key)
			return
		}
		result, err := s.service.ListIcebergS3MultipartParts(r.Context(), physicalBucket, key, uploadID, marker, maxParts)
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		response := icebergListPartsResult{
			Bucket:               requestedBucket,
			Key:                  key,
			UploadID:             uploadID,
			PartNumberMarker:     marker,
			NextPartNumberMarker: result.NextPartNumberMarker,
			MaxParts:             maxParts,
			IsTruncated:          result.IsTruncated,
			Parts:                make([]icebergListPart, 0, len(result.Parts)),
		}
		for _, part := range result.Parts {
			response.Parts = append(response.Parts, icebergListPart{
				PartNumber:   part.Number,
				LastModified: part.LastModified.UTC().Format(time.RFC3339),
				ETag:         `"` + part.ETag + `"`,
				Size:         part.Size,
			})
		}
		s.writeS3XML(w, http.StatusOK, response)
	case http.MethodPost:
		parts, err := decodeIcebergCompleteParts(http.MaxBytesReader(w, r.Body, maxIcebergS3CompleteBody))
		if err != nil {
			if isRequestBodyTooLarge(err) {
				s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "The multipart completion document exceeds the maximum allowed size.", key)
				return
			}
			s.writeS3Error(w, http.StatusBadRequest, "MalformedXML", err.Error(), key)
			return
		}
		object, err := s.service.CompleteIcebergS3Multipart(r.Context(), physicalBucket, key, uploadID, parts)
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		s.writeS3XML(w, http.StatusOK, icebergCompleteMultipartResult{
			Location: requestedBucket + "/" + key,
			Bucket:   requestedBucket,
			Key:      key,
			ETag:     `"` + object.ETag + `"`,
		})
	case http.MethodDelete:
		if err := s.service.AbortIcebergS3Multipart(r.Context(), physicalBucket, key, uploadID); err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
	}
}

func (s *Server) handleIcebergS3CopyObject(w http.ResponseWriter, r *http.Request, requestedBucket, key, physicalBucket string) {
	sourceBucket, sourceKey, sourcePhysicalBucket, err := s.resolveIcebergS3CopySource(r, requestedBucket, physicalBucket)
	if err != nil {
		s.writeIcebergS3CopySourceError(w, err, key)
		return
	}
	_ = sourceBucket

	metadataDirective, err := icebergS3Directive(r.Header.Get("x-amz-metadata-directive"), "metadata")
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
		return
	}
	taggingDirective, err := icebergS3Directive(r.Header.Get("x-amz-tagging-directive"), "tagging")
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
		return
	}
	replacementTags := map[string]string(nil)
	if taggingDirective == "REPLACE" {
		replacementTags, _, err = icebergS3TagsFromHeader(r.Header)
		if err != nil {
			s.writeS3Error(w, http.StatusBadRequest, "InvalidTag", err.Error(), key)
			return
		}
	} else if _, present := r.Header[http.CanonicalHeaderKey("x-amz-tagging")]; present {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "x-amz-tagging requires x-amz-tagging-directive REPLACE.", key)
		return
	}
	conditions, err := copyConditionsFromRequest(r)
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
		return
	}

	object, err := s.service.CopyIcebergS3Object(r.Context(), sourcePhysicalBucket, sourceKey, physicalBucket, key, storage.IcebergS3CopyOptions{
		ReplaceMetadata: metadataDirective == "REPLACE",
		ContentType:     r.Header.Get("Content-Type"),
		CacheControl:    r.Header.Get("Cache-Control"),
		Metadata:        s3UserMetadata(r),
		ReplaceTags:     taggingDirective == "REPLACE",
		Tags:            replacementTags,
		Conditions:      conditions,
	})
	if err != nil {
		s.writeIcebergS3ServiceError(w, err, key)
		return
	}
	modified := object.LastModified
	if modified.IsZero() {
		modified = time.Now().UTC()
	}
	s.writeS3XML(w, http.StatusOK, icebergCopyObjectResult{
		LastModified: modified.UTC().Format(time.RFC3339),
		ETag:         `"` + object.ETag + `"`,
	})
}

func (s *Server) handleIcebergS3UploadPartCopy(w http.ResponseWriter, r *http.Request, requestedBucket, key, physicalBucket, uploadID string) {
	number, err := strconv.Atoi(r.URL.Query().Get("partNumber"))
	if err != nil || number < 1 || number > 10000 {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidPart", "partNumber must be between 1 and 10000.", key)
		return
	}
	_, sourceKey, sourcePhysicalBucket, err := s.resolveIcebergS3CopySource(r, requestedBucket, physicalBucket)
	if err != nil {
		s.writeIcebergS3CopySourceError(w, err, key)
		return
	}
	start, end, ranged, err := parseIcebergS3CopySourceRange(r.Header.Get("x-amz-copy-source-range"))
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", "The x-amz-copy-source-range value must use bytes=start-end.", key)
		return
	}
	conditions, err := copyConditionsFromRequest(r)
	if err != nil {
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), key)
		return
	}
	part, err := s.service.CopyIcebergS3MultipartPart(r.Context(), sourcePhysicalBucket, sourceKey, physicalBucket, key, uploadID, number, start, end, ranged, conditions)
	if err != nil {
		s.writeIcebergS3ServiceError(w, err, key)
		return
	}
	modified := part.LastModified
	if modified.IsZero() {
		modified = time.Now().UTC()
	}
	s.writeS3XML(w, http.StatusOK, icebergCopyPartResult{
		LastModified: modified.UTC().Format(time.RFC3339),
		ETag:         `"` + part.ETag + `"`,
	})
}

func (s *Server) handleIcebergS3ObjectTagging(w http.ResponseWriter, r *http.Request, key, physicalBucket string) {
	switch r.Method {
	case http.MethodGet:
		values, err := s.service.GetIcebergS3ObjectTags(r.Context(), physicalBucket, key)
		if err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		s.writeS3XML(w, http.StatusOK, icebergS3TaggingResponse(values))
	case http.MethodPut:
		values, err := decodeIcebergS3Tagging(http.MaxBytesReader(w, r.Body, maxIcebergS3TaggingBody))
		if err != nil {
			if isRequestBodyTooLarge(err) {
				s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "The tagging document exceeds the maximum allowed size.", key)
				return
			}
			code := "InvalidTag"
			if errors.Is(err, errMalformedIcebergS3Tagging) {
				code = "MalformedXML"
			}
			s.writeS3Error(w, http.StatusBadRequest, code, err.Error(), key)
			return
		}
		if err := s.service.PutIcebergS3ObjectTags(r.Context(), physicalBucket, key, values); err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		if err := s.service.DeleteIcebergS3ObjectTags(r.Context(), physicalBucket, key); err != nil {
			s.writeIcebergS3ServiceError(w, err, key)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		s.writeS3Error(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource.", key)
	}
}

func (s *Server) resolveIcebergS3CopySource(r *http.Request, requestedBucket, physicalBucket string) (string, string, string, error) {
	sourceBucket, sourceKey, err := parseIcebergS3CopySource(r.Header.Get("x-amz-copy-source"))
	if err != nil {
		return "", "", "", err
	}
	// Unit/custom integrations that invoke the already-authorized handler
	// directly can copy within the same logical bucket without a metastore.
	if s.iceberg == nil {
		if sourceBucket != requestedBucket {
			return "", "", "", errIcebergS3CopySourceNotFound
		}
		return sourceBucket, sourceKey, physicalBucket, nil
	}
	resolved, matched, err := s.iceberg.ResolveS3Bucket(r.Context(), sourceBucket, sourceKey)
	if err != nil {
		return "", "", "", err
	}
	if !matched {
		return "", "", "", errIcebergS3CopySourceNotFound
	}
	return sourceBucket, sourceKey, resolved, nil
}

func (s *Server) writeIcebergS3CopySourceError(w http.ResponseWriter, err error, resource string) {
	switch {
	case errors.Is(err, errIcebergS3CopySourceNotFound):
		s.writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified copy source does not exist.", resource)
	case errors.Is(err, storage.ErrInvalidIcebergS3Request):
		s.writeS3Error(w, http.StatusBadRequest, "InvalidArgument", err.Error(), resource)
	default:
		s.writeS3Error(w, http.StatusInternalServerError, "InternalError", "Unable to resolve Iceberg copy source.", resource)
	}
}

func parseIcebergS3CopySource(value string) (string, string, error) {
	value = strings.TrimPrefix(strings.TrimSpace(value), "/")
	if strings.Contains(value, "?") {
		return "", "", fmt.Errorf("%w: copy source versionId is not supported", storage.ErrInvalidIcebergS3Request)
	}
	decoded, err := url.PathUnescape(value)
	if err != nil {
		return "", "", fmt.Errorf("%w: copy source is not valid URL encoding", storage.ErrInvalidIcebergS3Request)
	}
	parts := strings.SplitN(decoded, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("%w: invalid copy source", storage.ErrInvalidIcebergS3Request)
	}
	return parts[0], parts[1], nil
}

func icebergS3Directive(value, name string) (string, error) {
	value = strings.ToUpper(strings.TrimSpace(value))
	if value == "" {
		return "COPY", nil
	}
	if value != "COPY" && value != "REPLACE" {
		return "", fmt.Errorf("x-amz-%s-directive must be COPY or REPLACE", name)
	}
	return value, nil
}

func parseIcebergS3CopySourceRange(value string) (int64, int64, bool, error) {
	if value == "" {
		return 0, 0, false, nil
	}
	if !strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",") {
		return 0, 0, false, storage.ErrInvalidIcebergS3Range
	}
	parts := strings.SplitN(strings.TrimPrefix(value, "bytes="), "-", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, 0, false, storage.ErrInvalidIcebergS3Range
	}
	start, startErr := strconv.ParseInt(parts[0], 10, 64)
	end, endErr := strconv.ParseInt(parts[1], 10, 64)
	if startErr != nil || endErr != nil || start < 0 || end < start {
		return 0, 0, false, storage.ErrInvalidIcebergS3Range
	}
	return start, end, true, nil
}

func icebergS3TagsFromHeader(header http.Header) (map[string]string, bool, error) {
	raw, present := header[http.CanonicalHeaderKey("x-amz-tagging")]
	if !present {
		return nil, false, nil
	}
	if len(raw) != 1 {
		return nil, true, errors.New("x-amz-tagging must be supplied exactly once")
	}
	values, err := url.ParseQuery(raw[0])
	if err != nil {
		return nil, true, errors.New("x-amz-tagging is not valid URL encoding")
	}
	result := make(map[string]string, len(values))
	for key, entries := range values {
		if len(entries) != 1 {
			return nil, true, fmt.Errorf("duplicate object tag key %q", key)
		}
		result[key] = entries[0]
	}
	if _, err := miniotags.NewTags(result, true); err != nil {
		return nil, true, fmt.Errorf("invalid object tags: %w", err)
	}
	return result, true, nil
}

var errMalformedIcebergS3Tagging = errors.New("The XML you provided was not well-formed.")

func decodeIcebergS3Tagging(body io.Reader) (map[string]string, error) {
	var request icebergTaggingRequest
	decoder := xml.NewDecoder(body)
	if err := decoder.Decode(&request); err != nil {
		return nil, fmt.Errorf("%w: %w", errMalformedIcebergS3Tagging, err)
	}
	if request.XMLName.Local != "Tagging" || len(request.TagSets) != 1 || len(request.Unknown) != 0 || len(request.TagSets[0].Unknown) != 0 {
		return nil, errMalformedIcebergS3Tagging
	}
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, errMalformedIcebergS3Tagging
		}
		data, ok := token.(xml.CharData)
		if !ok || strings.TrimSpace(string(data)) != "" {
			return nil, errMalformedIcebergS3Tagging
		}
	}
	values := make(map[string]string, len(request.TagSets[0].Tags))
	for _, tag := range request.TagSets[0].Tags {
		if len(tag.Keys) != 1 || len(tag.Values) != 1 || len(tag.Unknown) != 0 {
			return nil, errMalformedIcebergS3Tagging
		}
		if _, duplicate := values[tag.Keys[0]]; duplicate {
			return nil, fmt.Errorf("duplicate object tag key %q", tag.Keys[0])
		}
		values[tag.Keys[0]] = tag.Values[0]
	}
	if _, err := miniotags.NewTags(values, true); err != nil {
		return nil, fmt.Errorf("invalid object tags: %w", err)
	}
	return values, nil
}

func icebergS3TaggingResponse(values map[string]string) icebergTagging {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := icebergTagging{TagSet: icebergTagSet{Tags: make([]icebergTag, 0, len(keys))}}
	for _, key := range keys {
		result.TagSet.Tags = append(result.TagSet.Tags, icebergTag{Key: key, Value: values[key]})
	}
	return result
}

func (s *Server) writeIcebergS3ServiceError(w http.ResponseWriter, err error, resource string) {
	switch {
	case errors.Is(err, s3auth.ErrInvalidSignature):
		s.writeS3Error(w, http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided.", resource)
	case isRequestBodyTooLarge(err):
		s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", resource)
	case errors.Is(err, storage.ErrBackendUnsupported):
		s.writeS3Error(w, http.StatusNotImplemented, "NotImplemented", err.Error(), resource)
	case errors.Is(err, storage.ErrSize):
		s.writeS3Error(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed object size.", resource)
	case errors.Is(err, storage.ErrNotFound):
		s.writeS3Error(w, http.StatusNotFound, "NoSuchKey", "The specified key does not exist.", resource)
	case errors.Is(err, storage.ErrPreconditionFailed):
		s.writeS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold", resource)
	case errors.Is(err, storage.ErrInvalidIcebergS3Range):
		s.writeS3Error(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested copy source range is not satisfiable.", resource)
	case errors.Is(err, storage.ErrInvalidPartOrder):
		s.writeS3Error(w, http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order. Parts must be ordered by part number.", resource)
	case errors.Is(err, storage.ErrInvalidPart):
		s.writeS3Error(w, http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found or the ETag did not match.", resource)
	case errors.Is(err, storage.ErrInvalidIcebergS3Request):
		s.writeS3Error(w, http.StatusBadRequest, "InvalidRequest", err.Error(), resource)
	default:
		response := minio.ToErrorResponse(err)
		if response.Code != "" {
			status := response.StatusCode
			if status == 0 {
				status = http.StatusInternalServerError
			}
			message := response.Message
			if message == "" {
				message = http.StatusText(status)
			}
			s.writeS3Error(w, status, response.Code, message, resource)
			return
		}
		s.writeS3Error(w, http.StatusInternalServerError, "InternalError", "An internal error occurred.", resource)
	}
}

func (s *Server) icebergS3UploadBodyLimit() int64 {
	limit := s.uploadBodyLimit()
	if limit <= 0 || limit > maxIcebergS3ObjectBody {
		return maxIcebergS3ObjectBody
	}
	return limit
}

func icebergListPartsParameters(r *http.Request) (int, int, error) {
	marker := 0
	if value := r.URL.Query().Get("part-number-marker"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 0 || parsed > 10000 {
			return 0, 0, errors.New("part-number-marker must be between 0 and 10000")
		}
		marker = parsed
	}
	maxParts := 1000
	if value := r.URL.Query().Get("max-parts"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 1000 {
			return 0, 0, errors.New("max-parts must be between 1 and 1000")
		}
		maxParts = parsed
	}
	return marker, maxParts, nil
}

func decodeIcebergCompleteParts(body io.Reader) ([]storage.IcebergS3CompletePart, error) {
	var request icebergCompleteMultipartRequest
	decoder := xml.NewDecoder(body)
	if err := decoder.Decode(&request); err != nil {
		return nil, fmt.Errorf("The XML you provided was not well-formed: %w", err)
	}
	if request.XMLName.Local != "CompleteMultipartUpload" || len(request.Unknown) != 0 {
		return nil, errors.New("The XML you provided was not well-formed.")
	}
	for {
		token, err := decoder.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("The XML you provided was not well-formed: %w", err)
		}
		data, ok := token.(xml.CharData)
		if !ok || strings.TrimSpace(string(data)) != "" {
			return nil, errors.New("The XML you provided was not well-formed.")
		}
	}
	parts := make([]storage.IcebergS3CompletePart, 0, len(request.Parts))
	for _, part := range request.Parts {
		if len(part.PartNumbers) != 1 || len(part.ETags) != 1 || len(part.Unknown) != 0 {
			return nil, errors.New("The XML you provided was not well-formed.")
		}
		parts = append(parts, storage.IcebergS3CompletePart{Number: part.PartNumbers[0], ETag: part.ETags[0]})
	}
	return parts, nil
}

func parseS3ByteRange(value string, size int64) (int64, int64, bool, error) {
	if value == "" {
		return 0, 0, false, nil
	}
	if size <= 0 || !strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",") {
		return 0, 0, false, errors.New("invalid range")
	}
	pieces := strings.SplitN(strings.TrimPrefix(value, "bytes="), "-", 2)
	if len(pieces) != 2 || (pieces[0] == "" && pieces[1] == "") {
		return 0, 0, false, errors.New("invalid range")
	}
	start, end := int64(0), size-1
	if pieces[0] == "" {
		count, err := strconv.ParseInt(pieces[1], 10, 64)
		if err != nil || count <= 0 {
			return 0, 0, false, errors.New("invalid range")
		}
		if count < size {
			start = size - count
		}
		return start, end, true, nil
	}
	parsedStart, err := strconv.ParseInt(pieces[0], 10, 64)
	if err != nil || parsedStart < 0 || parsedStart >= size {
		return 0, 0, false, errors.New("invalid range")
	}
	start = parsedStart
	if pieces[1] != "" {
		parsedEnd, err := strconv.ParseInt(pieces[1], 10, 64)
		if err != nil || parsedEnd < start {
			return 0, 0, false, errors.New("invalid range")
		}
		end = parsedEnd
		if end >= size {
			end = size - 1
		}
	}
	return start, end, true, nil
}

func applyS3ResponseOverrides(header http.Header, r *http.Request) {
	for query, name := range map[string]string{
		"response-cache-control":       "Cache-Control",
		"response-content-disposition": "Content-Disposition",
		"response-content-encoding":    "Content-Encoding",
		"response-content-language":    "Content-Language",
		"response-content-type":        "Content-Type",
		"response-expires":             "Expires",
	} {
		if value := r.URL.Query().Get(query); value != "" {
			header.Set(name, value)
		}
	}
}

func (s *Server) writeS3XML(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, xml.Header)
	_ = xml.NewEncoder(w).Encode(value)
}

type icebergInitiateMultipartResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

type icebergCompleteMultipartRequest struct {
	XMLName xml.Name                         `xml:"CompleteMultipartUpload"`
	Parts   []icebergCompleteMultipartPart   `xml:"Part"`
	Unknown []icebergUnknownMultipartElement `xml:",any"`
}

type icebergCompleteMultipartPart struct {
	PartNumbers []int                            `xml:"PartNumber"`
	ETags       []string                         `xml:"ETag"`
	Unknown     []icebergUnknownMultipartElement `xml:",any"`
}

type icebergUnknownMultipartElement struct {
	XMLName xml.Name
}

type icebergCompleteMultipartResult struct {
	XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

type icebergCopyObjectResult struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type icebergCopyPartResult struct {
	XMLName      xml.Name `xml:"CopyPartResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type icebergTagging struct {
	XMLName xml.Name      `xml:"Tagging"`
	TagSet  icebergTagSet `xml:"TagSet"`
}

type icebergTagSet struct {
	Tags []icebergTag `xml:"Tag"`
}

type icebergTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

type icebergTaggingRequest struct {
	XMLName xml.Name                       `xml:"Tagging"`
	TagSets []icebergTagSetRequest         `xml:"TagSet"`
	Unknown []icebergUnknownTaggingElement `xml:",any"`
}

type icebergTagSetRequest struct {
	Tags    []icebergTagRequest            `xml:"Tag"`
	Unknown []icebergUnknownTaggingElement `xml:",any"`
}

type icebergTagRequest struct {
	Keys    []string                       `xml:"Key"`
	Values  []string                       `xml:"Value"`
	Unknown []icebergUnknownTaggingElement `xml:",any"`
}

type icebergUnknownTaggingElement struct {
	XMLName xml.Name
}

type icebergListPartsResult struct {
	XMLName              xml.Name          `xml:"ListPartsResult"`
	Bucket               string            `xml:"Bucket"`
	Key                  string            `xml:"Key"`
	UploadID             string            `xml:"UploadId"`
	PartNumberMarker     int               `xml:"PartNumberMarker"`
	NextPartNumberMarker int               `xml:"NextPartNumberMarker,omitempty"`
	MaxParts             int               `xml:"MaxParts"`
	IsTruncated          bool              `xml:"IsTruncated"`
	Parts                []icebergListPart `xml:"Part"`
}

type icebergListPart struct {
	PartNumber   int    `xml:"PartNumber"`
	LastModified string `xml:"LastModified,omitempty"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}
