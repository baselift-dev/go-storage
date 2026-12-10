package server

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

type renderRoundTripperFunc func(*http.Request) (*http.Response, error)

func (fn renderRoundTripperFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func TestRequestImgproxyRetriesTransportAndNativeRetryStatuses(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{Transport: renderRoundTripperFunc(func(request *http.Request) (*http.Response, error) {
		if got := request.Header.Get("Accept"); got != "image/avif" {
			t.Errorf("Accept = %q, want image/avif", got)
		}
		switch attempts.Add(1) {
		case 1:
			return nil, errors.New("temporary connection failure")
		case 2:
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Retry-After": {"0"}},
				Body:       io.NopCloser(strings.NewReader("retry")),
				Request:    request,
			}, nil
		default:
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     make(http.Header),
				Body:       io.NopCloser(strings.NewReader("image")),
				Request:    request,
			}, nil
		}
	})}

	response, err := requestImgproxy(t.Context(), client, "http://imgproxy/image", "image/avif")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
	if string(body) != "image" {
		t.Fatalf("body = %q, want image", body)
	}
}

func TestRequestImgproxyDoesNotRetryNonRetryableStatus(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{Transport: renderRoundTripperFunc(func(request *http.Request) (*http.Response, error) {
		attempts.Add(1)
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("bad request")),
			Request:    request,
		}, nil
	})}
	response, err := requestImgproxy(t.Context(), client, "http://imgproxy/image", "")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", response.StatusCode)
	}
}

func TestImgproxyRetryDelayUsesBackoffAndClampsRetryAfter(t *testing.T) {
	now := time.Date(2026, 9, 6, 0, 0, 0, 0, time.UTC)
	if got := imgproxyRetryDelay(4, "", now); got != 800*time.Millisecond {
		t.Fatalf("attempt-four delay = %s, want 800ms", got)
	}
	if got := imgproxyRetryDelay(0, "2", now); got != time.Second {
		t.Fatalf("Retry-After delay = %s, want 1s clamp", got)
	}
	if got := imgproxyRetryDelay(0, now.Add(-time.Second).Format(http.TimeFormat), now); got != 0 {
		t.Fatalf("expired Retry-After delay = %s, want 0", got)
	}
}

func TestClassifyImgproxyErrorMapsSourceImageValidationFailuresBeforeStatus(t *testing.T) {
	tests := []struct {
		name           string
		upstreamStatus int
		body           string
		wantMessage    string
	}{
		{
			name:           "incompatible HEIF reported as internal error",
			upstreamStatus: http.StatusInternalServerError,
			body:           "Can't download source image: Image is not compatible with heic/avif",
			wantMessage:    "The source image is invalid or unsupported for rendering",
		},
		{
			name:           "unsupported source type",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Can't download source image: Source image type not supported",
			wantMessage:    "The source image is invalid or unsupported for rendering",
		},
		{
			name:           "invalid source with whitespace",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Invalid source image \n",
			wantMessage:    "The source image is invalid or unsupported for rendering",
		},
		{
			name:           "broken or unsupported image",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Broken or unsupported image\t",
			wantMessage:    "The source image is invalid or unsupported for rendering",
		},
		{
			name:           "invalid TIFF",
			upstreamStatus: http.StatusInternalServerError,
			body:           "Can't download source image: invalid TIFF format: image dimensions are not specified",
			wantMessage:    "The source image is invalid or unsupported for rendering",
		},
		{
			name:           "source resolution",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Can't download source image: Source image resolution is too big",
			wantMessage:    "The source image resolution is too large to process",
		},
		{
			name:           "source frame resolution",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Can't download source image: Source image frame resolution is too big",
			wantMessage:    "The source image frame resolution is too large to process",
		},
		{
			name:           "source file size",
			upstreamStatus: http.StatusUnprocessableEntity,
			body:           "Can't download source image: Source image file is too big",
			wantMessage:    "The source image file is too large to process",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			status, kind, message := classifyImgproxyError(test.upstreamStatus, test.body)
			if status != http.StatusBadRequest || kind != "InvalidRequest" || message != test.wantMessage {
				t.Fatalf("classifyImgproxyError() = (%d, %q, %q), want (400, %q, %q)", status, kind, message, "InvalidRequest", test.wantMessage)
			}
		})
	}
}

func TestClassifyImgproxyErrorKeepsUnrecognizedServerFailuresInternal(t *testing.T) {
	status, kind, message := classifyImgproxyError(
		http.StatusInternalServerError,
		"Can't download source image: https://internal.example/private.png: 404",
	)
	if status != http.StatusInternalServerError || kind != "ImageProcessingError" || message != "Image transformation failed" {
		t.Fatalf("classifyImgproxyError() = (%d, %q, %q), want (500, %q, %q)", status, kind, message, "ImageProcessingError", "Image transformation failed")
	}
}

func TestParseImageTransformOptionsMatchesNativeContract(t *testing.T) {
	maxResolution := 16_000_000
	got, err := parseImageTransformOptions(url.Values{
		"width":   {"9000"},
		"height":  {"1"},
		"resize":  {"contain"},
		"quality": {"80"},
		"format":  {"avif"},
	}, 10, 2000, &maxResolution)
	if err != nil {
		t.Fatal(err)
	}
	wantPublic := []string{"height:10", "width:2000", "resizing_type:fit", "quality:80", "format:avif"}
	if !reflect.DeepEqual(got.publicSegments, wantPublic) {
		t.Fatalf("public segments = %#v, want %#v", got.publicSegments, wantPublic)
	}
	wantProxy := append(append([]string{}, wantPublic...), "max_src_resolution:16000000")
	if !reflect.DeepEqual(got.proxySegments, wantProxy) {
		t.Fatalf("proxy segments = %#v, want %#v", got.proxySegments, wantProxy)
	}
}

func TestParseImageTransformOptionsDefaultsAndOrigin(t *testing.T) {
	got, err := parseImageTransformOptions(url.Values{
		"width":  {"100"},
		"height": {"0"},
		"format": {"origin"},
	}, 1, 2000, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"width:100", "resizing_type:fill"}
	if !reflect.DeepEqual(got.publicSegments, want) || !reflect.DeepEqual(got.proxySegments, want) {
		t.Fatalf("segments = public %#v proxy %#v, want %#v", got.publicSegments, got.proxySegments, want)
	}
	if got.format != "origin" {
		t.Fatalf("format = %q", got.format)
	}
}

func TestParseImageTransformOptionsRejectsInvalidValues(t *testing.T) {
	tests := []url.Values{
		{"width": {"-1"}},
		{"height": {""}},
		{"quality": {"19"}},
		{"quality": {"101"}},
		{"resize": {"stretch"}},
		{"resize": {""}},
		{"resize": {"cover", "fill"}},
		{"format": {"jpeg"}},
		{"format": {""}},
		{"width": {"1", "2"}},
	}
	for _, values := range tests {
		if _, err := parseImageTransformOptions(values, 1, 2000, nil); err == nil {
			t.Fatalf("accepted invalid query %#v", values)
		}
	}
}

func TestImageTransformRequestAndSignedClaimsUseCanonicalProtectedValues(t *testing.T) {
	width := 32
	quality := 80
	request := imageTransformRequest{Width: &width, Resize: "contain", Format: "webp", Quality: &quality}
	minted, err := parseImageTransformOptions(request.values(), 1, 2000, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(minted.publicSegments, ","), "width:32,resizing_type:fit,quality:80,format:webp"; got != want {
		t.Fatalf("minted segments = %q, want %q", got, want)
	}
	transformations, format, err := signedImageTransformClaims(&request, 1, 2000)
	if err != nil {
		t.Fatal(err)
	}
	if transformations != "width:32,resize:contain,quality:80,format:webp" || format != "webp" {
		t.Fatalf("signed claims = %q/%q", transformations, format)
	}

	// Native signed tokens retain the client-level resize name and convert it
	// only when rendering. The current query is intentionally irrelevant.
	maxResolution := 1_000_000
	signed, err := parseSignedImageTransformOptions(auth.ObjectTokenClaims{
		Transformations: "width:32,resize:contain,quality:80,format:webp",
		Format:          "webp",
	}, 1, 2000, &maxResolution)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(signed.publicSegments, ","), "width:32,resizing_type:fit,quality:80,format:webp"; got != want {
		t.Fatalf("signed public segments = %q, want %q", got, want)
	}
	if got, want := strings.Join(signed.proxySegments, ","), "width:32,resizing_type:fit,quality:80,format:webp,max_src_resolution:1000000"; got != want {
		t.Fatalf("signed proxy segments = %q, want %q", got, want)
	}
	if signed.format != "webp" {
		t.Fatalf("signed format = %q", signed.format)
	}
}

func TestSignedImageTransformClaimsOriginAndDefaults(t *testing.T) {
	width := 9000
	request := imageTransformRequest{Width: &width, Format: "origin"}
	transformations, format, err := signedImageTransformClaims(&request, 10, 2000)
	if err != nil {
		t.Fatal(err)
	}
	if transformations != "width:2000,resize:cover" || format != "origin" {
		t.Fatalf("signed claims = %q/%q", transformations, format)
	}
	options, err := parseSignedImageTransformOptions(auth.ObjectTokenClaims{Transformations: transformations, Format: format}, 10, 2000, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(options.publicSegments, ",")
	if options.format != "origin" || got != "width:2000,resizing_type:fill" {
		t.Fatalf("parsed origin options = %#v", options)
	}
}

func TestParseSignedImageTransformOptionsRejectsUnsignedOrAmbiguousSegments(t *testing.T) {
	tests := []auth.ObjectTokenClaims{
		{Transformations: "width:32,width:64"},
		{Transformations: "width:32,max_src_resolution:999999999"},
		{Transformations: "width:32/evil"},
		{Transformations: "format:webp", Format: "avif"},
	}
	for _, claims := range tests {
		if _, err := parseSignedImageTransformOptions(claims, 1, 2000, nil); err == nil {
			t.Fatalf("accepted invalid signed transformations: %#v", claims)
		}
	}
}

func TestSetRenderDownloadHeader(t *testing.T) {
	header := make(http.Header)
	setRenderDownloadHeader(header, url.Values{"download": {"a b/图.png"}})
	want := "attachment; filename=a%20b%2F%E5%9B%BE.png; filename*=UTF-8''a%20b%2F%E5%9B%BE.png"
	if got := header.Get("Content-Disposition"); got != want {
		t.Fatalf("Content-Disposition = %q, want %q", got, want)
	}

	header = make(http.Header)
	setRenderDownloadHeader(header, url.Values{"download": {""}})
	if got := header.Get("Content-Disposition"); got != "attachment;" {
		t.Fatalf("empty download disposition = %q", got)
	}
}

func TestReadyRequiresImageDependencies(t *testing.T) {
	server := New(config.Config{ImageTransformationEnabled: true})
	if err := server.Ready(); err == nil {
		t.Fatal("Ready accepted enabled image transformation without dependencies")
	}
	server = New(config.Config{
		ImageTransformationEnabled: true,
		ImgproxyURL:                "http://imgproxy",
		RenderSourceURL:            "http://storage-api",
	})
	if err := server.Ready(); err != nil {
		t.Fatalf("Ready rejected configured image transformation: %v", err)
	}
}
