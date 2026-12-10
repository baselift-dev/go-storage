package server

import (
	"encoding/json"
	"regexp"
)

var tusNumericCacheControl = regexp.MustCompile(`^-?\d+$`)

func normalizeTusCacheControl(value string) string {
	if tusNumericCacheControl.MatchString(value) {
		return "max-age=" + value
	}
	return "no-cache"
}

func parseTusUserMetadata(metadata map[string]string) map[string]any {
	raw := metadata["metadata"]
	if raw == "" {
		raw = metadata["userMetadata"]
	}
	if raw == "" {
		return nil
	}
	var result map[string]any
	// Native Storage warns and proceeds when custom TUS JSON is malformed.
	if json.Unmarshal([]byte(raw), &result) != nil {
		return nil
	}
	return result
}
