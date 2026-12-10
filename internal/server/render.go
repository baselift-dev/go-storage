package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

type imageTransformOptions struct {
	proxySegments  []string
	publicSegments []string
	format         string
}

type imageTransformRequest struct {
	Height  *int   `json:"height"`
	Width   *int   `json:"width"`
	Resize  string `json:"resize"`
	Format  string `json:"format"`
	Quality *int   `json:"quality"`
}

func (request imageTransformRequest) values() url.Values {
	values := make(url.Values)
	if request.Height != nil {
		values.Set("height", strconv.Itoa(*request.Height))
	}
	if request.Width != nil {
		values.Set("width", strconv.Itoa(*request.Width))
	}
	if request.Resize != "" {
		values.Set("resize", request.Resize)
	}
	if request.Format != "" {
		values.Set("format", request.Format)
	}
	if request.Quality != nil {
		values.Set("quality", strconv.Itoa(*request.Quality))
	}
	return values
}

func signedImageTransformClaims(request *imageTransformRequest, minSize, maxSize int) (string, string, error) {
	if request == nil {
		return "", "", nil
	}
	options, err := parseImageTransformOptions(request.values(), minSize, maxSize, nil)
	if err != nil {
		return "", "", err
	}
	segments := append([]string(nil), options.publicSegments...)
	for index, segment := range segments {
		if strings.HasPrefix(segment, "resizing_type:") {
			resize := request.Resize
			if resize == "" {
				resize = "cover"
			}
			segments[index] = "resize:" + resize
		}
	}
	return strings.Join(segments, ","), request.Format, nil
}

const (
	imgproxyMaxRetries      = 5
	imgproxyRetryMinTimeout = 50 * time.Millisecond
	imgproxyRetryMaxTimeout = time.Second
)

var imgproxyRetryStatuses = map[int]struct{}{
	http.StatusRequestTimeout:      {},
	http.StatusTooManyRequests:     {},
	http.StatusInternalServerError: {},
	http.StatusBadGateway:          {},
	http.StatusServiceUnavailable:  {},
	http.StatusGatewayTimeout:      {},
}

type imgproxySourceImageError struct {
	pattern *regexp.Regexp
	message string
}

var imgproxySourceImageErrors = []imgproxySourceImageError{
	{regexp.MustCompile(`(?i)Image is not compatible with\b`), "The source image is invalid or unsupported for rendering"},
	{regexp.MustCompile(`(?i)Source image type not supported`), "The source image is invalid or unsupported for rendering"},
	{regexp.MustCompile(`(?i)invalid TIFF format:`), "The source image is invalid or unsupported for rendering"},
	{regexp.MustCompile(`(?i)^Invalid source image$`), "The source image is invalid or unsupported for rendering"},
	{regexp.MustCompile(`(?i)^Broken or unsupported image$`), "The source image is invalid or unsupported for rendering"},
	{regexp.MustCompile(`(?i)Source image resolution is too big`), "The source image resolution is too large to process"},
	{regexp.MustCompile(`(?i)Source image frame resolution is too big`), "The source image frame resolution is too large to process"},
	{regexp.MustCompile(`(?i)Source image file is too big`), "The source image file is too large to process"},
}

// renderSourceTenantParam is the query parameter that carries the tenant of a render source URL.
const renderSourceTenantParam = "tenant"

func (s *Server) handleRender(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || s.config.ImgproxyURL == "" || s.config.RenderSourceURL == "" {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/render/image/"), "/", 3)
	if len(parts) != 3 || parts[1] == "" || parts[2] == "" {
		s.writeError(w, 400, "400", "InvalidRequest", "Bucket and object key are required")
		return
	}
	bucket, name := parts[1], parts[2]
	var claims auth.Claims
	var signedClaims *auth.ObjectTokenClaims
	switch parts[0] {
	case "public":
		bucketIsPublic, err := s.service.IsBucketPublic(r.Context(), bucket)
		if s.storageBucketError(w, err) {
			return
		}
		if !bucketIsPublic {
			s.storageBucketError(w, storage.ErrNotFound)
			return
		}
		claims = auth.Claims{Raw: map[string]any{}}
	case "authenticated":
		var ok bool
		claims, ok = s.claims(w, r)
		if !ok {
			return
		}
	case "sign":
		verified, verifyErr := s.verifyObjectTokenClaims(r.Context(), r.URL.Query().Get("token"), bucket+"/"+name, "download")
		if verifyErr != nil {
			s.writeError(w, 400, "400", "InvalidSignature", "invalid signed URL token")
			return
		}
		signedClaims = &verified
		claims = trustedObjectClaims("")
	default:
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}

	allowPublic := parts[0] == "public"
	object, err := s.service.GetObjectMetadata(r.Context(), claims, bucket, name, allowPublic)
	if s.storageObjectError(w, err) {
		return
	}
	versionID := requestVersionID(r)
	if signedClaims != nil {
		versionID = nil
		if signedClaims.VersionID != "" {
			versionID = &signedClaims.VersionID
		}
	}
	if versionID != nil && object.Version != *versionID {
		s.storageObjectError(w, storage.ErrNotFound)
		return
	}

	var transforms imageTransformOptions
	if signedClaims != nil {
		transforms, err = parseSignedImageTransformOptions(
			*signedClaims,
			s.config.ImageTransformationLimitMinSize,
			s.config.ImageTransformationLimitMaxSize,
			s.config.ImageTransformationMaxResolution,
		)
	} else {
		transforms, err = parseImageTransformOptions(
			r.URL.Query(),
			s.config.ImageTransformationLimitMinSize,
			s.config.ImageTransformationLimitMaxSize,
			s.config.ImageTransformationMaxResolution,
		)
	}
	if err != nil {
		s.writeError(w, 400, "400", "InvalidRequest", err.Error())
		return
	}

	key, err := s.objectSigningKey(r.Context())
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", "Unable to resolve signing key")
		return
	}
	token, err := auth.MintObjectTokenClaimsWithKey(key, auth.ObjectTokenClaims{
		URL: bucket + "/" + name, Scope: "download", VersionID: object.Version,
	}, time.Minute)
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", "Unable to sign render source")
		return
	}
	source := s.config.RenderSourceURL + "/object/sign/" + url.PathEscape(bucket) + "/" + pathEscape(name) + "?token=" + url.QueryEscape(token)
	if s.config.MultiTenant {
		// imgproxy calls this service without the gateway's X-Forwarded-Host; the tenant goes
		// into the source URL instead (resolved by renderSourceTenant, verified by the token).
		source += "&" + renderSourceTenantParam + "=" + url.QueryEscape(s.config.TenantID)
	}
	targetParts := []string{s.config.ImgproxyURL, "public"}
	targetParts = append(targetParts, transforms.proxySegments...)
	targetParts = append(targetParts, "plain", url.PathEscape(source))
	target := strings.Join(targetParts, "/")

	timeout := s.config.ImgproxyRequestTimeout
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	accept := ""
	if transforms.format != "origin" {
		accept = r.Header.Get("Accept")
	}
	response, err := requestImgproxy(r.Context(), &http.Client{Timeout: timeout}, target, accept)
	if err != nil {
		s.writeError(w, 500, "500", "InternalError", "Image transformation failed")
		return
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
		status, kind, message := classifyImgproxyError(response.StatusCode, string(body))
		s.writeError(w, status, strconv.Itoa(status), kind, message)
		return
	}

	if ct := response.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	if length := response.Header.Get("Content-Length"); length != "" {
		w.Header().Set("Content-Length", length)
	}
	if modified := response.Header.Get("Last-Modified"); modified != "" {
		w.Header().Set("Last-Modified", modified)
	} else {
		w.Header().Set("Last-Modified", object.UpdatedAt.UTC().Format(http.TimeFormat))
	}
	if signedClaims != nil {
		w.Header().Set("Expires", time.Unix(signedClaims.Exp, 0).UTC().Format(http.TimeFormat))
	} else if cacheControl, ok := object.Metadata["cacheControl"].(string); ok && cacheControl != "" {
		w.Header().Set("Cache-Control", cacheControl)
	}
	if etag := objectETag(object); etag != "" {
		w.Header().Set("ETag", "\""+etag+"\"")
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("X-Robots-Tag", "none")
	if len(transforms.publicSegments) > 0 {
		w.Header().Set("X-Transformations", strings.Join(transforms.publicSegments, ","))
	}
	setRenderDownloadHeader(w.Header(), r.URL.Query())
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, response.Body)
}

func classifyImgproxyError(upstreamStatus int, body string) (status int, kind, message string) {
	trimmedBody := strings.TrimSpace(body)
	for _, known := range imgproxySourceImageErrors {
		if known.pattern.MatchString(trimmedBody) {
			return http.StatusBadRequest, "InvalidRequest", known.message
		}
	}

	if upstreamStatus == http.StatusTooManyRequests {
		return http.StatusTooManyRequests, "ImageProcessingError", "Too many requests"
	}
	if upstreamStatus >= 500 {
		return http.StatusInternalServerError, "ImageProcessingError", "Image transformation failed"
	}
	return http.StatusBadRequest, "ImageProcessingError", "The source image is invalid or unsupported for rendering"
}

// requestImgproxy mirrors native Storage's six-attempt GET policy. Retrying is
// deliberately completed before response headers are sent to the client: a
// response stream cannot be replayed safely after any body bytes escape.
func requestImgproxy(ctx context.Context, client *http.Client, target, accept string) (*http.Response, error) {
	if client == nil {
		client = http.DefaultClient
	}
	for attempt := 0; ; attempt++ {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		if accept != "" {
			request.Header.Set("Accept", accept)
		}
		response, requestErr := client.Do(request)
		_, retryStatus := imgproxyRetryStatuses[statusCode(response)]
		if requestErr == nil && (!retryStatus || attempt >= imgproxyMaxRetries) {
			return response, nil
		}
		if requestErr != nil && (attempt >= imgproxyMaxRetries || ctx.Err() != nil) {
			return nil, requestErr
		}

		retryAfter := ""
		if response != nil {
			retryAfter = response.Header.Get("Retry-After")
			// Reuse the underlying connection where possible without buffering an
			// unbounded error response from a misbehaving renderer.
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 64<<10))
			_ = response.Body.Close()
		}
		delay := imgproxyRetryDelay(attempt, retryAfter, time.Now())
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func statusCode(response *http.Response) int {
	if response == nil {
		return 0
	}
	return response.StatusCode
}

func imgproxyRetryDelay(attempt int, retryAfter string, now time.Time) time.Duration {
	delay := imgproxyRetryMinTimeout << min(attempt, 8)
	if delay > imgproxyRetryMaxTimeout {
		delay = imgproxyRetryMaxTimeout
	}
	if seconds, err := strconv.Atoi(strings.TrimSpace(retryAfter)); err == nil && seconds >= 0 {
		delay = time.Duration(seconds) * time.Second
	} else if when, err := http.ParseTime(retryAfter); err == nil {
		delay = when.Sub(now)
	}
	if delay < 0 {
		return 0
	}
	if delay > imgproxyRetryMaxTimeout {
		return imgproxyRetryMaxTimeout
	}
	return delay
}

func parseImageTransformOptions(values url.Values, minSize, maxSize int, maxResolution *int) (imageTransformOptions, error) {
	if minSize < 1 {
		minSize = 1
	}
	if maxSize < minSize {
		maxSize = 2000
		if maxSize < minSize {
			maxSize = minSize
		}
	}
	width, widthSet, err := imageInteger(values, "width", 0, int(^uint(0)>>1))
	if err != nil {
		return imageTransformOptions{}, err
	}
	height, heightSet, err := imageInteger(values, "height", 0, int(^uint(0)>>1))
	if err != nil {
		return imageTransformOptions{}, err
	}
	resize, resizeSet, err := imageString(values, "resize")
	if err != nil {
		return imageTransformOptions{}, err
	}
	if !resizeSet {
		resize = "cover"
	} else if resize != "cover" && resize != "contain" && resize != "fill" {
		return imageTransformOptions{}, fmt.Errorf("resize must be cover, contain, or fill")
	}
	format, formatSet, err := imageString(values, "format")
	if err != nil {
		return imageTransformOptions{}, err
	}
	if formatSet && format != "origin" && format != "avif" && format != "webp" {
		return imageTransformOptions{}, fmt.Errorf("format must be origin, avif, or webp")
	}
	quality, qualitySet, err := imageInteger(values, "quality", 20, 100)
	if err != nil {
		return imageTransformOptions{}, err
	}

	result := imageTransformOptions{format: format}
	if heightSet && height > 0 {
		height = clampImageSize(height, minSize, maxSize)
		segment := "height:" + strconv.Itoa(height)
		result.proxySegments = append(result.proxySegments, segment)
		result.publicSegments = append(result.publicSegments, segment)
	}
	if widthSet && width > 0 {
		width = clampImageSize(width, minSize, maxSize)
		segment := "width:" + strconv.Itoa(width)
		result.proxySegments = append(result.proxySegments, segment)
		result.publicSegments = append(result.publicSegments, segment)
	}
	if width > 0 || height > 0 {
		resizeType := map[string]string{"cover": "fill", "contain": "fit", "fill": "force"}[resize]
		segment := "resizing_type:" + resizeType
		result.proxySegments = append(result.proxySegments, segment)
		result.publicSegments = append(result.publicSegments, segment)
	}
	if qualitySet {
		segment := "quality:" + strconv.Itoa(quality)
		result.proxySegments = append(result.proxySegments, segment)
		result.publicSegments = append(result.publicSegments, segment)
	}
	if format != "" && format != "origin" {
		segment := "format:" + format
		result.proxySegments = append(result.proxySegments, segment)
		result.publicSegments = append(result.publicSegments, segment)
	}
	if maxResolution != nil && *maxResolution > 0 {
		result.proxySegments = append(result.proxySegments, "max_src_resolution:"+strconv.Itoa(*maxResolution))
	}
	return result, nil
}

// parseSignedImageTransformOptions uses only transformation values protected
// by the signed token. Query parameters are deliberately excluded: otherwise
// a caller could turn a URL signed for a small thumbnail into an arbitrary
// high-cost transform for the lifetime of the token.
func parseSignedImageTransformOptions(claims auth.ObjectTokenClaims, minSize, maxSize int, maxResolution *int) (imageTransformOptions, error) {
	values := make(url.Values)
	if claims.Transformations != "" {
		for _, segment := range strings.Split(claims.Transformations, ",") {
			name, value, found := strings.Cut(segment, ":")
			if !found || value == "" {
				return imageTransformOptions{}, fmt.Errorf("invalid signed image transformation")
			}
			switch name {
			case "height", "width", "resize", "format", "quality":
				if values.Has(name) {
					return imageTransformOptions{}, fmt.Errorf("duplicate signed image transformation %s", name)
				}
				values.Set(name, value)
			default:
				return imageTransformOptions{}, fmt.Errorf("unsupported signed image transformation %s", name)
			}
		}
	}
	options, err := parseImageTransformOptions(values, minSize, maxSize, maxResolution)
	if err != nil {
		return imageTransformOptions{}, err
	}
	if claims.Format != "" {
		if claims.Format == "origin" && options.format == "" {
			options.format = "origin"
		} else if options.format != claims.Format {
			return imageTransformOptions{}, fmt.Errorf("signed image format does not match transformations")
		}
	}
	return options, nil
}

func imageInteger(values url.Values, name string, minimum, maximum int) (int, bool, error) {
	raw, present := values[name]
	if !present {
		return 0, false, nil
	}
	if len(raw) != 1 || strings.TrimSpace(raw[0]) == "" {
		return 0, false, fmt.Errorf("%s must be an integer", name)
	}
	value, err := strconv.Atoi(raw[0])
	if err != nil || value < minimum || value > maximum {
		return 0, false, fmt.Errorf("%s must be an integer between %d and %d", name, minimum, maximum)
	}
	return value, true, nil
}

func imageString(values url.Values, name string) (string, bool, error) {
	raw, present := values[name]
	if !present {
		return "", false, nil
	}
	if len(raw) != 1 || raw[0] == "" {
		return "", false, fmt.Errorf("%s must be a non-empty string", name)
	}
	return raw[0], true, nil
}

func clampImageSize(value, minimum, maximum int) int {
	if value < minimum {
		return minimum
	}
	if value > maximum {
		return maximum
	}
	return value
}

func setRenderDownloadHeader(header http.Header, values url.Values) {
	raw, present := values["download"]
	if !present || len(raw) == 0 {
		return
	}
	if raw[0] == "" {
		header.Set("Content-Disposition", "attachment;")
		return
	}
	filename := url.PathEscape(raw[0])
	header.Set("Content-Disposition", "attachment; filename="+filename+"; filename*=UTF-8''"+filename)
}

func pathEscape(value string) string {
	segments := strings.Split(value, "/")
	for i := range segments {
		segments[i] = url.PathEscape(segments[i])
	}
	return strings.Join(segments, "/")
}
