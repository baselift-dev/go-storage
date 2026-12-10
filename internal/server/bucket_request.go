package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

var fileSizeWithUnitPattern = regexp.MustCompile(`(?i)^([0-9]+(?:\.[0-9]+)?)(gb|mb|kb|b)$`)
var semanticVersionPattern = regexp.MustCompile(`([0-9]+)\.([0-9]+)\.([0-9]+)`)

// optionalFileSize preserves the distinction between an omitted field and an
// explicit JSON null. Native Storage uses that distinction when a PUT clears a
// bucket limit, and also accepts human-readable decimal units such as 100MB.
type optionalFileSize struct {
	Set   bool
	Value *int64
}

func (v *optionalFileSize) UnmarshalJSON(raw []byte) error {
	v.Set = true
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		v.Value = nil
		return nil
	}
	if len(trimmed) > 0 && trimmed[0] == '"' {
		var value string
		if err := json.Unmarshal(trimmed, &value); err != nil {
			return err
		}
		parsed, err := parseFileSize(value)
		if err != nil {
			return err
		}
		v.Value = &parsed
		return nil
	}
	var number json.Number
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	if err := decoder.Decode(&number); err != nil {
		return errors.New("file_size_limit must be an integer, a size string, or null")
	}
	parsed, err := number.Int64()
	if err != nil || parsed < 0 {
		return errors.New("file_size_limit must be a non-negative integer")
	}
	v.Value = &parsed
	return nil
}

func parseFileSize(value string) (int64, error) {
	matches := fileSizeWithUnitPattern.FindStringSubmatch(strings.TrimSpace(value))
	if matches == nil {
		return 0, errors.New("invalid file size format, hint: use 20GB / 20MB / 30KB / 3B")
	}
	number, err := strconv.ParseFloat(matches[1], 64)
	if err != nil {
		return 0, errors.New("invalid file size format, hint: use 20GB / 20MB / 30KB / 3B")
	}
	multiplier := float64(1)
	switch strings.ToUpper(matches[2]) {
	case "KB":
		multiplier = 1e3
	case "MB":
		multiplier = 1e6
	case "GB":
		multiplier = 1e9
	}
	bytesValue := number * multiplier
	if math.IsNaN(bytesValue) || math.IsInf(bytesValue, 0) || bytesValue < 0 || bytesValue > math.MaxInt64 || math.Trunc(bytesValue) != bytesValue {
		return 0, fmt.Errorf("file size %q does not resolve to a whole number of bytes", value)
	}
	return int64(bytesValue), nil
}

type optionalMimeTypes struct {
	Set   bool
	Value []string
}

func parseBucketListOptions(r *http.Request) (storage.ListBucketOptions, error) {
	query := r.URL.Query()
	options := storage.ListBucketOptions{
		Search:     query.Get("search"),
		SortColumn: query.Get("sortColumn"),
		SortOrder:  strings.ToLower(query.Get("sortOrder")),
	}
	if options.SortColumn != "" && options.SortColumn != "id" && options.SortColumn != "name" && options.SortColumn != "created_at" && options.SortColumn != "updated_at" {
		return storage.ListBucketOptions{}, errors.New("sortColumn must be id, name, created_at, or updated_at")
	}
	if options.SortOrder != "" && options.SortOrder != "asc" && options.SortOrder != "desc" {
		return storage.ListBucketOptions{}, errors.New("sortOrder must be asc or desc")
	}
	if query.Has("limit") {
		value, err := strconv.Atoi(query.Get("limit"))
		if err != nil || value < 1 {
			return storage.ListBucketOptions{}, errors.New("limit must be a positive integer")
		}
		options.Limit = &value
	}
	if query.Has("offset") {
		value, err := strconv.Atoi(query.Get("offset"))
		if err != nil || value < 0 {
			return storage.ListBucketOptions{}, errors.New("offset must be a non-negative integer")
		}
		options.Offset = &value
	}
	return options, nil
}

func omitBucketTypeForLegacyClient(r *http.Request) bool {
	return versionBefore(r.Header.Get("X-Client-Info"), "supabase-py/", [3]int{2, 18, 0}) ||
		versionBefore(r.UserAgent(), "storage3 v", [3]int{0, 12, 1})
}

func versionBefore(value, marker string, minimum [3]int) bool {
	index := strings.Index(strings.ToLower(value), strings.ToLower(marker))
	if index < 0 {
		return false
	}
	matches := semanticVersionPattern.FindStringSubmatch(value[index+len(marker):])
	if matches == nil {
		return false
	}
	for i := 0; i < 3; i++ {
		part, _ := strconv.Atoi(matches[i+1])
		if part < minimum[i] {
			return true
		}
		if part > minimum[i] {
			return false
		}
	}
	return false
}

func (v *optionalMimeTypes) UnmarshalJSON(raw []byte) error {
	v.Set = true
	if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		v.Value = nil
		return nil
	}
	if err := json.Unmarshal(raw, &v.Value); err != nil {
		return errors.New("allowed_mime_types must be an array of strings or null")
	}
	filtered := v.Value[:0]
	for _, mimeType := range v.Value {
		if mimeType != "" {
			filtered = append(filtered, mimeType)
		}
	}
	v.Value = filtered
	return nil
}
