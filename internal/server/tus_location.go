package server

import (
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/config"
)

const tusSignedPathSuffix = "/sign"

// TUSRoute is the externally visible TUS route after removing TUS_URL_PATH and
// the optional signed-upload segment. UploadID is empty for collection routes.
type TUSRoute struct {
	UploadID string
	Signed   bool
}

// MatchTUSRoute matches only the configured TUS path, its /sign collection,
// and their single-segment upload resources. It deliberately does not use a
// raw prefix match, so /upload/resumable-other cannot enter the TUS handler.
func MatchTUSRoute(tusURLPath, requestPath string) (TUSRoute, bool) {
	basePath, err := config.NormalizeTUSURLPath(tusURLPath)
	if err != nil || requestPath == "" {
		return TUSRoute{}, false
	}
	requestPath, err = config.NormalizeTUSURLPath(requestPath)
	if err != nil {
		return TUSRoute{}, false
	}
	if requestPath == basePath {
		return TUSRoute{}, true
	}
	if !strings.HasPrefix(requestPath, basePath+"/") {
		return TUSRoute{}, false
	}

	remainder := strings.TrimPrefix(requestPath, basePath+"/")
	route := TUSRoute{}
	if remainder == "sign" {
		route.Signed = true
		return route, true
	}
	if strings.HasPrefix(remainder, "sign/") {
		route.Signed = true
		remainder = strings.TrimPrefix(remainder, "sign/")
	}
	if remainder == "" || strings.Contains(remainder, "/") {
		return TUSRoute{}, false
	}
	route.UploadID = remainder
	return route, true
}

// BuildTUSLocation returns the absolute Location value for a newly-created TUS
// upload. It has no external side effects; all proxy inputs come from request.
// The signed argument should be taken from MatchTUSRoute rather than inferred
// from a loose suffix check.
func BuildTUSLocation(cfg config.Config, request *http.Request, uploadID string, signed bool) (string, error) {
	if request == nil {
		return "", fmt.Errorf("TUS Location request is nil")
	}
	basePath, err := config.NormalizeTUSURLPath(cfg.TUSURLPath)
	if err != nil {
		return "", fmt.Errorf("invalid TUS URL path: %w", err)
	}
	if !validTUSUploadID(uploadID) {
		return "", fmt.Errorf("invalid TUS upload id")
	}

	scheme := "http"
	if request.TLS != nil {
		scheme = "https"
	} else if request.URL != nil && request.URL.Scheme != "" {
		scheme = request.URL.Scheme
	}
	host := request.Host
	publicURL := strings.TrimSpace(cfg.StoragePublicURL)
	if publicURL != "" {
		parsed, parseErr := url.Parse(publicURL)
		if parseErr != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
			return "", fmt.Errorf("invalid STORAGE_PUBLIC_URL")
		}
		scheme = parsed.Scheme
		host = parsed.Host
	} else {
		if forwardedProto := firstForwardedValue(request.Header.Get("X-Forwarded-Proto")); forwardedProto != "" {
			scheme = strings.ToLower(forwardedProto)
		}
		if forwardedHost := firstForwardedValue(request.Header.Get("X-Forwarded-Host")); forwardedHost != "" {
			host = forwardedHost
			if forwardedPort := strings.TrimSpace(request.Header.Get("X-Forwarded-Port")); forwardedPort != "" && forwardedPort != "80" && forwardedPort != "443" {
				portNumber, parseErr := strconv.Atoi(forwardedPort)
				if parseErr != nil || portNumber < 1 || portNumber > 65535 {
					return "", fmt.Errorf("invalid X-Forwarded-Port")
				}
				host, err = authorityWithPort(host, forwardedPort)
				if err != nil {
					return "", err
				}
			}
		}
	}
	if cfg.IsProduction {
		scheme = "https"
	}
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("invalid TUS Location scheme %q", scheme)
	}
	if err := validateAuthority(host); err != nil {
		return "", err
	}

	if cfg.RequestAllowXForwardedPath {
		forwardedPrefix, prefixErr := normalizeForwardedPrefix(request.Header.Get("X-Forwarded-Prefix"))
		if prefixErr != nil {
			return "", prefixErr
		}
		basePath = forwardedPrefix + basePath
	}
	if signed {
		basePath += tusSignedPathSuffix
	}

	location := scheme + "://" + host + basePath + "/" + uploadID
	parsedLocation, err := url.Parse(location)
	if err != nil || !parsedLocation.IsAbs() || parsedLocation.Host == "" {
		return "", fmt.Errorf("generated TUS Location is not absolute")
	}
	return location, nil
}

func validTUSUploadID(uploadID string) bool {
	if uploadID == "" || strings.ContainsAny(uploadID, `/\\?#`) || url.PathEscape(uploadID) != uploadID {
		return false
	}
	for _, r := range uploadID {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func firstForwardedValue(value string) string {
	if before, _, found := strings.Cut(value, ","); found {
		value = before
	}
	return strings.TrimSpace(value)
}

func normalizeForwardedPrefix(value string) (string, error) {
	if strings.Contains(value, ",") {
		return "", fmt.Errorf("invalid X-Forwarded-Prefix")
	}
	value = strings.TrimRight(value, "/")
	if value == "" {
		return "", nil
	}
	normalized, err := config.NormalizeTUSURLPath(value)
	if err != nil {
		return "", fmt.Errorf("invalid X-Forwarded-Prefix: %w", err)
	}
	return normalized, nil
}

func authorityWithPort(authority, port string) (string, error) {
	if err := validateAuthority(authority); err != nil {
		return "", err
	}
	parsed, _ := url.Parse("http://" + authority)
	hostname := parsed.Hostname()
	if strings.Contains(hostname, ":") {
		return net.JoinHostPort(hostname, port), nil
	}
	return hostname + ":" + port, nil
}

func validateAuthority(authority string) error {
	if authority == "" || strings.ContainsAny(authority, `/\\?#@`) {
		return fmt.Errorf("invalid TUS Location host")
	}
	for _, r := range authority {
		if r <= 0x20 || r == 0x7f {
			return fmt.Errorf("invalid TUS Location host")
		}
	}
	parsed, err := url.Parse("http://" + authority)
	if err != nil || parsed.Host != authority || parsed.Hostname() == "" || parsed.Path != "" {
		return fmt.Errorf("invalid TUS Location host")
	}
	if port := parsed.Port(); port != "" {
		portNumber, err := strconv.Atoi(port)
		if err != nil || portNumber < 1 || portNumber > 65535 {
			return fmt.Errorf("invalid TUS Location host port")
		}
	}
	return nil
}
