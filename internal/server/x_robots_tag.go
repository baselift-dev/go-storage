package server

import (
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

var errInvalidRobotsTag = errors.New("invalid X-Robots-Tag header")

var simpleRobotsRules = map[string]struct{}{
	"all": {}, "noindex": {}, "nofollow": {}, "none": {},
	"nosnippet": {}, "indexifembedded": {}, "notranslate": {}, "noimageindex": {},
}

func objectRobotsTag(object storage.Object) string {
	value, _ := object.Metadata["xRobotsTag"].(string)
	if validateRobotsTag(value) {
		return strings.TrimSpace(value)
	}
	return "none"
}

// validateRobotsTag mirrors the native allow-list. It deliberately rejects
// control characters before a value can reach net/http's response headers.
func validateRobotsTag(value string) bool {
	value = strings.TrimSpace(value)
	if value == "" || strings.ContainsAny(value, "\r\n\x00") {
		return false
	}
	for _, raw := range strings.Split(value, ",") {
		rule := strings.TrimSpace(raw)
		if rule == "" || !validateRobotsRule(rule) {
			return false
		}
	}
	return true
}

func validateRobotsRule(rule string) bool {
	if _, ok := simpleRobotsRules[rule]; ok {
		return true
	}
	name, value, found := strings.Cut(rule, ":")
	if !found {
		return false
	}
	name, value = strings.TrimSpace(name), strings.TrimSpace(value)
	if value == "" {
		return false
	}
	switch name {
	case "max-snippet":
		n, err := strconv.Atoi(value)
		return err == nil && n >= 0
	case "max-video-preview":
		n, err := strconv.Atoi(value)
		return err == nil && n >= -1
	case "max-image-preview":
		return value == "none" || value == "standard" || value == "large"
	case "unavailable_after":
		_, err := time.Parse(time.RFC1123, value)
		if err == nil {
			return true
		}
		_, err = time.Parse(time.RFC3339, value)
		return err == nil
	default:
		// The native validator treats an otherwise-valid prefix as a user-agent
		// and recursively validates the rules that follow it.
		if strings.ContainsAny(name, " \t") {
			return false
		}
		return validateRobotsTag(value)
	}
}
