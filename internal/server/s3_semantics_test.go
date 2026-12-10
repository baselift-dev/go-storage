package server

import (
	"crypto/md5"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/auth"
)

func TestValidateS3ContentMD5(t *testing.T) {
	body := []byte("<Delete/>")
	sum := md5.Sum(body)
	valid := base64.StdEncoding.EncodeToString(sum[:])
	if code, message := validateS3ContentMD5(valid, body); code != "" || message != "" {
		t.Fatalf("valid digest rejected: %s %s", code, message)
	}
	if code, _ := validateS3ContentMD5("", body); code != "" {
		t.Fatalf("optional digest rejected with %s", code)
	}
	if code, _ := validateS3ContentMD5("not-base64", body); code != "InvalidDigest" {
		t.Fatalf("invalid encoding code = %q", code)
	}
	other := md5.Sum([]byte("other"))
	if code, _ := validateS3ContentMD5(base64.StdEncoding.EncodeToString(other[:]), body); code != "BadDigest" {
		t.Fatalf("mismatched digest code = %q", code)
	}
}

func TestParseS3DeleteRequestUsesXMLSemantics(t *testing.T) {
	request, err := parseS3DeleteRequest(strings.NewReader(`<Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Object><Key>a&amp;b</Key></Object><Object><Key>目录/c</Key></Object><Quiet>true</Quiet></Delete>`))
	if err != nil {
		t.Fatal(err)
	}
	if len(request.Objects) != 2 || request.Objects[0].Key != "a&b" || request.Objects[1].Key != "目录/c" || !request.Quiet {
		t.Fatalf("decoded request = %#v", request)
	}
	for _, malformed := range []string{
		`<Delete><Object><Key>a</Object></Delete>`,
		`<Delete><Object><Key>&bogus;</Key></Object></Delete>`,
		`<Delete></Delete>`,
		`<Other><Object><Key>a</Key></Object></Other>`,
		`<Delete><Object><Key>a</Key></Object></Delete><Delete/>`,
	} {
		if _, err := parseS3DeleteRequest(strings.NewReader(malformed)); err == nil {
			t.Fatalf("malformed XML accepted: %s", malformed)
		}
	}
}

func TestS3ContinuationTokenAndURLEncoding(t *testing.T) {
	key := "目录/a b+?.txt"
	token := encodeS3ContinuationToken(key)
	decoded, err := decodeS3ContinuationToken(token)
	if err != nil || decoded != key {
		t.Fatalf("token round trip = %q, %v", decoded, err)
	}
	for _, invalid := range []string{"1000", "!!!!", encodeS3ContinuationToken(key) + "AA=="} {
		if _, err := decodeS3ContinuationToken(invalid); err == nil {
			t.Fatalf("invalid token accepted: %q", invalid)
		}
	}
	if got, want := s3URLEncode(key), "%E7%9B%AE%E5%BD%95%2Fa%20b%2B%3F.txt"; got != want {
		t.Fatalf("encoded key = %q, want %q", got, want)
	}
}

func TestListMultipartUploadsRejectsInvalidQueryBeforeStorage(t *testing.T) {
	server := &Server{}
	for _, target := range []string{
		"/s3/bucket?uploads&max-uploads=-1",
		"/s3/bucket?uploads&max-uploads=1001",
		"/s3/bucket?uploads&max-uploads=not-an-integer",
		"/s3/bucket?uploads&encoding-type=base64",
	} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		response := httptest.NewRecorder()
		server.handleS3Bucket(response, request, auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}, "bucket")
		if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "<Code>InvalidArgument</Code>") {
			t.Fatalf("%s => status=%d body=%s", target, response.Code, response.Body.String())
		}
	}
}

func TestCopyConditionsFromRequest(t *testing.T) {
	request := httptest.NewRequest(http.MethodPut, "/s3/bucket/key", nil)
	request.Header.Set("x-amz-copy-source-if-match", `"etag"`)
	request.Header.Set("x-amz-copy-source-if-modified-since", "Mon, 02 Jan 2006 15:04:05 GMT")
	conditions, err := copyConditionsFromRequest(request)
	if err != nil || conditions.IfMatch != `"etag"` || conditions.IfModifiedSince == nil || !conditions.IfModifiedSince.Equal(time.Date(2006, 1, 2, 15, 4, 5, 0, time.UTC)) {
		t.Fatalf("conditions = %#v, %v", conditions, err)
	}
	request.Header.Set("x-amz-copy-source-if-unmodified-since", "not-a-date")
	if _, err := copyConditionsFromRequest(request); err == nil {
		t.Fatal("invalid copy date accepted")
	}
}
