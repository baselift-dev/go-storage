package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/zhangjunzhao/go-storage/internal/vector"
)

const (
	vectorRequestBodyLimit = int64(1 << 20)
	putVectorsBodyLimit    = int64(20 << 20)
)

var vectorRequestFields = map[string]map[string]struct{}{
	"/vector/CreateVectorBucket": fields("vectorBucketName"),
	"/vector/DeleteVectorBucket": fields("vectorBucketName"),
	"/vector/GetVectorBucket":    fields("vectorBucketName"),
	"/vector/ListVectorBuckets":  fields("prefix", "nextToken", "maxResults"),
	"/vector/CreateIndex":        fields("vectorBucketName", "indexName", "dataType", "dimension", "distanceMetric", "metadataConfiguration"),
	"/vector/DeleteIndex":        fields("vectorBucketName", "indexName"),
	"/vector/GetIndex":           fields("vectorBucketName", "indexName"),
	"/vector/ListIndexes":        fields("vectorBucketName", "prefix", "nextToken", "maxResults"),
	"/vector/PutVectors":         fields("vectorBucketName", "indexName", "vectors"),
	"/vector/ListVectors":        fields("vectorBucketName", "indexName", "indexArn", "nextToken", "maxResults", "returnData", "returnMetadata", "segmentCount", "segmentIndex"),
	"/vector/GetVectors":         fields("vectorBucketName", "indexName", "keys", "returnData", "returnMetadata"),
	"/vector/QueryVectors":       fields("vectorBucketName", "indexName", "indexArn", "queryVector", "filter", "topK", "returnMetadata", "returnDistance"),
	"/vector/DeleteVectors":      fields("vectorBucketName", "indexName", "keys"),
}

func fields(names ...string) map[string]struct{} {
	result := make(map[string]struct{}, len(names))
	for _, name := range names {
		result[name] = struct{}{}
	}
	return result
}

func decodeVectorRequest(w http.ResponseWriter, r *http.Request, output *vectorRequest) (int, error) {
	limit := vectorRequestBodyLimit
	if r.URL.Path == "/vector/PutVectors" {
		limit = putVectorsBodyLimit
	}
	encoded, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return http.StatusRequestEntityTooLarge, fmt.Errorf("request body exceeds %d bytes", limit)
		}
		return http.StatusBadRequest, vector.ErrInvalid
	}
	if err := rejectDuplicateJSONKeys(encoded); err != nil {
		return http.StatusBadRequest, vector.ErrInvalid
	}
	var raw map[string]json.RawMessage
	if err := decodeOneJSON(encoded, &raw, false); err != nil || raw == nil {
		return http.StatusBadRequest, vector.ErrInvalid
	}
	allowed, knownRoute := vectorRequestFields[r.URL.Path]
	if !knownRoute {
		return http.StatusNotFound, errors.New("Route not found")
	}
	for name := range raw {
		if _, ok := allowed[name]; !ok {
			return http.StatusBadRequest, fmt.Errorf("unknown field %q", name)
		}
	}
	if err := decodeOneJSON(encoded, output, true); err != nil {
		return http.StatusBadRequest, vector.ErrInvalid
	}
	if err := validateDecodedVectorRequest(r.URL.Path, raw, output); err != nil {
		return http.StatusBadRequest, err
	}
	return http.StatusOK, nil
}

func decodeOneJSON(encoded []byte, target any, strict bool) error {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	if strict {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request must contain exactly one JSON value")
	}
	return nil
}

func validateDecodedVectorRequest(path string, raw map[string]json.RawMessage, body *vectorRequest) error {
	require := func(names ...string) error {
		for _, name := range names {
			if _, ok := raw[name]; !ok {
				return fmt.Errorf("missing required field %q", name)
			}
		}
		return nil
	}
	requireBucket := func() error {
		if err := require("vectorBucketName"); err != nil {
			return err
		}
		if !vector.ValidBucketName(body.VectorBucketName) {
			return vector.ErrInvalid
		}
		return nil
	}
	requireIndex := func() error {
		if err := requireBucket(); err != nil {
			return err
		}
		if err := require("indexName"); err != nil {
			return err
		}
		if !vector.ValidIndexName(body.IndexName) {
			return vector.ErrInvalid
		}
		return nil
	}

	switch path {
	case "/vector/CreateVectorBucket", "/vector/DeleteVectorBucket", "/vector/GetVectorBucket":
		return requireBucket()
	case "/vector/ListVectorBuckets":
		return nil
	case "/vector/CreateIndex":
		if err := requireIndex(); err != nil {
			return err
		}
		if err := require("dataType", "dimension", "distanceMetric"); err != nil {
			return err
		}
		if _, configured := raw["metadataConfiguration"]; configured {
			if body.MetadataConfiguration == nil {
				return vector.ErrInvalid
			}
			var metadataRaw map[string]json.RawMessage
			if err := json.Unmarshal(raw["metadataConfiguration"], &metadataRaw); err != nil {
				return vector.ErrInvalid
			}
			if _, ok := metadataRaw["nonFilterableMetadataKeys"]; !ok {
				return errors.New("metadataConfiguration.nonFilterableMetadataKeys is required")
			}
			keys := body.MetadataConfiguration.NonFilterableMetadataKeys
			if len(keys) < 1 || len(keys) > 10 {
				return vector.ErrInvalid
			}
			seen := make(map[string]struct{}, len(keys))
			for _, key := range keys {
				if len(key) < 1 || len(key) > 63 {
					return vector.ErrInvalid
				}
				if _, exists := seen[key]; exists {
					return vector.ErrInvalid
				}
				seen[key] = struct{}{}
			}
		}
		return nil
	case "/vector/DeleteIndex", "/vector/GetIndex":
		return requireIndex()
	case "/vector/ListIndexes":
		return requireBucket()
	case "/vector/PutVectors":
		if err := requireIndex(); err != nil {
			return err
		}
		if err := require("vectors"); err != nil {
			return err
		}
		if len(body.Vectors) < 1 || len(body.Vectors) > 500 {
			return vector.ErrInvalid
		}
		for _, item := range body.Vectors {
			if item.Data == nil || len(item.Data.Float32) == 0 {
				return vector.ErrInvalid
			}
		}
		return nil
	case "/vector/ListVectors":
		if err := requireIndex(); err != nil {
			return err
		}
		if (body.SegmentCount == nil) != (body.SegmentIndex == nil) {
			return errors.New("segmentCount and segmentIndex must be provided together")
		}
		if body.SegmentCount != nil && (*body.SegmentCount < 1 || *body.SegmentCount > 16 || *body.SegmentIndex < 0 || *body.SegmentIndex >= *body.SegmentCount) {
			return vector.ErrInvalid
		}
		return nil
	case "/vector/GetVectors", "/vector/DeleteVectors":
		if err := requireIndex(); err != nil {
			return err
		}
		return require("keys")
	case "/vector/QueryVectors":
		if err := requireIndex(); err != nil {
			return err
		}
		if err := require("queryVector", "topK"); err != nil {
			return err
		}
		if body.QueryVector == nil || len(body.QueryVector.Float32) == 0 || body.TopK == nil || *body.TopK < 1 || *body.TopK > 100 {
			return vector.ErrInvalid
		}
		return nil
	default:
		return errors.New("Route not found")
	}
}

// rejectDuplicateJSONKeys walks all values, including metadata and nested
// filters. encoding/json otherwise silently keeps the last duplicate and
// accepts explicit null for pointer-backed optional fields, while the native
// Vector schemas reject both forms.
func rejectDuplicateJSONKeys(encoded []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var walk func() error
	walk = func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if token == nil {
			return errors.New("JSON null is not allowed")
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]struct{}{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return errors.New("object key is not a string")
				}
				if _, exists := seen[key]; exists {
					return fmt.Errorf("duplicate field %q", key)
				}
				seen[key] = struct{}{}
				if err := walk(); err != nil {
					return err
				}
			}
			closing, err := decoder.Token()
			if err != nil || closing != json.Delim('}') {
				return errors.New("invalid JSON object")
			}
		case '[':
			for decoder.More() {
				if err := walk(); err != nil {
					return err
				}
			}
			closing, err := decoder.Token()
			if err != nil || closing != json.Delim(']') {
				return errors.New("invalid JSON array")
			}
		default:
			return errors.New("unexpected JSON delimiter")
		}
		return nil
	}
	if err := walk(); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("request must contain exactly one JSON value")
	}
	return nil
}
