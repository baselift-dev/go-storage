package s3auth

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestVerifyPresignedRequest(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	values := url.Values{
		"X-Amz-Algorithm":     {"AWS4-HMAC-SHA256"},
		"X-Amz-Credential":    {accessKey + "/" + shortDate + "/us-east-1/s3/aws4_request"},
		"X-Amz-Date":          {date},
		"X-Amz-Expires":       {"60"},
		"X-Amz-SignedHeaders": {"host"},
	}
	request := httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?"+values.Encode(), nil)
	canonical := strings.Join([]string{request.Method, canonicalPath(request, Forwarded{}), canonicalQuery(request.URL), canonicalHeaders(request, []string{"host"}, Forwarded{}), "host", "UNSIGNED-PAYLOAD"}, "\n")
	scope := shortDate + "/us-east-1/s3/aws4_request"
	signature := hashHMACHex(derive(secret, shortDate, "us-east-1", "s3"), "AWS4-HMAC-SHA256\n"+date+"\n"+scope+"\n"+hashHex(canonical))
	values.Set("X-Amz-Signature", signature)
	request = httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?"+values.Encode(), nil)
	if err := Verify(request, accessKey, secret); err != nil {
		t.Fatalf("Verify() = %v", err)
	}
	values.Set("X-Amz-Signature", "0000000000000000000000000000000000000000000000000000000000000000")
	request = httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?"+values.Encode(), nil)
	if err := Verify(request, accessKey, secret); err == nil {
		t.Fatal("Verify() accepted a tampered presigned signature")
	}
}

func TestVerifyPresignedRequestTakesPrecedenceOverInjectedAuthorization(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"

	for _, authorization := range []string{
		"Bearer injected-by-proxy",
		"Basic Zm9vOmJhcg==",
	} {
		request := signedPresignedRequest(t, accessKey, secret, []byte("signed payload"), nil)
		request.Header.Set("Authorization", authorization)
		if err := Verify(request, accessKey, secret); err != nil {
			t.Errorf("Verify() with Authorization %q = %v", authorization, err)
		}
	}

	request := signedPresignedRequest(t, accessKey, secret, []byte("signed payload"), nil)
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 invalid")
	if err := Verify(request, accessKey, secret); !errors.Is(err, ErrInvalidSignature) {
		t.Errorf("Verify() gave a query signature precedence over an AWS4 header: %v", err)
	}
}

func TestAccessKeyUsesNativeHeaderAndQueryPrecedence(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?X-Amz-Credential=query-access%2F20260906%2Fus-east-1%2Fs3%2Faws4_request", nil)
	request.Header.Set("Authorization", "Bearer injected-by-proxy")
	if got := AccessKey(request); got != "query-access" {
		t.Fatalf("AccessKey() with non-AWS Authorization = %q", got)
	}

	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=header-access/20260906/us-east-1/s3/aws4_request, SignedHeaders=host, Signature="+strings.Repeat("0", 64))
	if got := AccessKey(request); got != "header-access" {
		t.Fatalf("AccessKey() with AWS4 Authorization = %q", got)
	}
}

func TestVerifyPresignedRequestRejectsExpiredSignature(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	signedAt := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second)
	shortDate := signedAt.Format("20060102")
	date := signedAt.Format("20060102T150405Z")
	values := url.Values{
		"X-Amz-Algorithm":     {"AWS4-HMAC-SHA256"},
		"X-Amz-Credential":    {accessKey + "/" + shortDate + "/us-east-1/s3/aws4_request"},
		"X-Amz-Date":          {date},
		"X-Amz-Expires":       {"60"},
		"X-Amz-SignedHeaders": {"host"},
	}
	request := httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?"+values.Encode(), nil)
	canonical := strings.Join([]string{request.Method, canonicalPath(request, Forwarded{}), canonicalQuery(request.URL), canonicalHeaders(request, []string{"host"}, Forwarded{}), "host", "UNSIGNED-PAYLOAD"}, "\n")
	scope := shortDate + "/us-east-1/s3/aws4_request"
	values.Set("X-Amz-Signature", hashHMACHex(derive(secret, shortDate, "us-east-1", "s3"), "AWS4-HMAC-SHA256\n"+date+"\n"+scope+"\n"+hashHex(canonical)))
	request = httptest.NewRequest(http.MethodGet, "http://storage.example/s3/bucket/object?"+values.Encode(), nil)
	if err := Verify(request, accessKey, secret); err == nil {
		t.Fatal("Verify() accepted an expired presigned request")
	}
}

func TestVerifyPresignedRequestValidatesLiteralPayload(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	payload := []byte("signed payload")
	request := signedPresignedRequest(t, accessKey, secret, payload, nil)
	request.Body = io.NopCloser(strings.NewReader("wrong payload!"))
	request.ContentLength = int64(len("wrong payload!"))
	if err := Verify(request, accessKey, secret); err != nil {
		t.Fatalf("signature envelope should verify before body read: %v", err)
	}
	if _, err := io.ReadAll(request.Body); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered presigned body error = %v, want ErrInvalidSignature", err)
	}
}

func TestVerifyRejectsUnsignedOperationChangingAmzHeader(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	request := signedPresignedRequest(t, accessKey, secret, nil, nil)
	request.Header.Set("X-Amz-Copy-Source", "/private/source")
	if err := Verify(request, accessKey, secret); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("Verify() with unsigned copy source = %v, want ErrInvalidSignature", err)
	}

	request = signedHeaderRequest(t, accessKey, secret, []byte("body"))
	request.Header.Set("X-Amz-Metadata-Directive", "REPLACE")
	if err := Verify(request, accessKey, secret); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("header Verify() with unsigned directive = %v, want ErrInvalidSignature", err)
	}
}

func TestVerifyHeaderRequestValidatesPayload(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	payload := []byte("signed payload")
	request := signedHeaderRequest(t, accessKey, secret, payload)
	if err := Verify(request, accessKey, secret); err != nil {
		t.Fatalf("Verify() = %v", err)
	}
	data, err := io.ReadAll(request.Body)
	if err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("verified body = %q, %v", data, err)
	}

	request = signedHeaderRequest(t, accessKey, secret, payload)
	request.Body = io.NopCloser(strings.NewReader("tampered body"))
	request.ContentLength = int64(len("tampered body"))
	if err := Verify(request, accessKey, secret); err != nil {
		t.Fatalf("signature envelope should verify before body read: %v", err)
	}
	if _, err := io.ReadAll(request.Body); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered payload error = %v, want ErrInvalidSignature", err)
	}

	// MinIO's upload path reads an exact Content-Length-sized buffer. The
	// verifier must not return all requested bytes together with the terminal
	// error, because io.ReadFull-style consumers may discard that error.
	request = signedHeaderRequest(t, accessKey, secret, payload)
	request.Body = io.NopCloser(strings.NewReader("wrong payload!"))
	request.ContentLength = int64(len("wrong payload!"))
	if err := Verify(request, accessKey, secret); err != nil {
		t.Fatalf("signature envelope should verify before exact body read: %v", err)
	}
	buffer := make([]byte, request.ContentLength)
	if n, err := io.ReadFull(request.Body, buffer); !errors.Is(err, ErrInvalidSignature) || n != 0 {
		t.Fatalf("exact tampered read = (%d, %v), want (0, ErrInvalidSignature)", n, err)
	}
}

func TestVerifyForServiceRequiresExactS3VectorsScope(t *testing.T) {
	const (
		accessKey = "vectors-access"
		secret    = "vectors-secret"
	)
	request := signedHeaderRequestForService(t, accessKey, secret, []byte("{}"), ServiceS3Vectors)
	if err := VerifyForService(request, accessKey, secret, ServiceS3Vectors); err != nil {
		t.Fatalf("VerifyForService(s3vectors) = %v", err)
	}

	request = signedHeaderRequestForService(t, accessKey, secret, []byte("{}"), ServiceS3)
	if err := VerifyForService(request, accessKey, secret, ServiceS3Vectors); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("VerifyForService accepted s3 scope for vector API: %v", err)
	}
}

func TestDecodeAWSChunkedReaderStreamsAndVerifiesChunks(t *testing.T) {
	const secret = "test-secret"
	request, body := signedChunkedRequest(t, secret, streamingPayload, [][]byte{[]byte("hello "), []byte("world")}, nil)
	request.Body = io.NopCloser(bytes.NewReader(body))
	reader, length, err := DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if length != int64(len("hello world")) {
		t.Fatalf("decoded length = %d", length)
	}
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(decoded) != "hello world" {
		t.Fatalf("decoded body = %q", decoded)
	}

	request, body = signedChunkedRequest(t, secret, streamingPayload, [][]byte{[]byte("original")}, nil)
	body[bytes.Index(body, []byte("original"))] ^= 1
	request.Body = io.NopCloser(bytes.NewReader(body))
	reader, _, err = DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := io.ReadAll(reader); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered chunk error = %v, want ErrInvalidSignature", err)
	}
}

func TestDecodeAWSChunkedReaderAcceptsTrailerFraming(t *testing.T) {
	const secret = "test-secret"
	request, body := signedChunkedRequest(t, secret, streamingTrailerPayload, [][]byte{[]byte("payload")}, []string{"x-amz-meta-checksum: ok"})
	request.Body = io.NopCloser(bytes.NewReader(body))
	reader, _, err := DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(decoded) != "payload" {
		t.Fatalf("decoded body = %q", decoded)
	}
}

func TestDecodeAWSChunkedReaderRejectsOversizedChunkBeforeAllocation(t *testing.T) {
	const secret = "test-secret"
	request, _ := signedChunkedRequest(t, secret, streamingPayload, nil, nil)
	request.Body = io.NopCloser(strings.NewReader("800001;chunk-signature=" + strings.Repeat("0", 64) + "\r\n"))
	reader, _, err := DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := io.ReadAll(reader); err == nil || !strings.Contains(err.Error(), "chunk length") {
		t.Fatalf("oversized chunk error = %v", err)
	}
}

func TestDecodeAWSChunkedReaderVerifiesTerminalBeforeLastBytes(t *testing.T) {
	const secret = "test-secret"
	payload := []byte("exact-length payload")
	request, body := signedChunkedRequest(t, secret, streamingPayload, [][]byte{payload}, nil)
	terminalOffset := bytes.LastIndex(body, []byte("0;chunk-signature="))
	if terminalOffset < 0 {
		t.Fatal("test body has no terminal frame")
	}
	// Corrupt only the terminal signature. A consumer that asks for exactly
	// the decoded Content-Length must see the error before any last-frame data.
	body[terminalOffset+len("0;chunk-signature=")] ^= 1
	request.Body = io.NopCloser(bytes.NewReader(body))
	reader, _, err := DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	buffer := make([]byte, len(payload))
	if n, err := io.ReadFull(reader, buffer); !errors.Is(err, ErrInvalidSignature) || n != 0 {
		t.Fatalf("exact read with forged terminal = (%d, %v), want (0, ErrInvalidSignature)", n, err)
	}

	request, body = signedChunkedRequest(t, secret, streamingPayload, [][]byte{payload}, nil)
	request.Body = io.NopCloser(bytes.NewReader(body[:bytes.LastIndex(body, []byte("0;chunk-signature="))]))
	reader, _, err = DecodeAWSChunkedReader(request, secret)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if n, err := io.ReadFull(reader, buffer); err == nil || n != 0 {
		t.Fatalf("exact read without terminal = (%d, %v), want (0, error)", n, err)
	}
}

func signedChunkedRequest(t *testing.T, secret, mode string, chunks [][]byte, trailers []string) (*http.Request, []byte) {
	t.Helper()
	date := "20260906T120000Z"
	shortDate := date[:8]
	scope := shortDate + "/us-east-1/s3/aws4_request"
	previous := strings.Repeat("1", 64)
	key := derive(secret, shortDate, "us-east-1", "s3")
	var encoded bytes.Buffer
	decodedLength := 0
	for _, chunk := range chunks {
		digest := sha256.Sum256(chunk)
		toSign := strings.Join([]string{"AWS4-HMAC-SHA256-PAYLOAD", date, scope, previous, emptyPayloadHash, fmt.Sprintf("%x", digest[:])}, "\n")
		signature := hashHMACHex(key, toSign)
		fmt.Fprintf(&encoded, "%x;chunk-signature=%s\r\n", len(chunk), signature)
		encoded.Write(chunk)
		encoded.WriteString("\r\n")
		decodedLength += len(chunk)
		previous = signature
	}
	emptyDigest := sha256.Sum256(nil)
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256-PAYLOAD", date, scope, previous, emptyPayloadHash, fmt.Sprintf("%x", emptyDigest[:])}, "\n")
	terminal := hashHMACHex(key, toSign)
	fmt.Fprintf(&encoded, "0;chunk-signature=%s\r\n", terminal)
	if mode == streamingTrailerPayload {
		for _, trailer := range trailers {
			encoded.WriteString(trailer + "\r\n")
		}
		encoded.WriteString("\r\n")
	} else {
		encoded.WriteString("\r\n")
	}
	request := httptest.NewRequest(http.MethodPut, "http://storage.example/s3/bucket/object", nil)
	request.Header.Set("X-Amz-Date", date)
	request.Header.Set("X-Amz-Content-Sha256", mode)
	request.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(decodedLength))
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=test-access/"+scope+", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature="+strings.Repeat("1", 64))
	return request, encoded.Bytes()
}

func signedHeaderRequest(t *testing.T, accessKey, secret string, payload []byte) *http.Request {
	return signedHeaderRequestForService(t, accessKey, secret, payload, ServiceS3)
}

func signedHeaderRequestForService(t *testing.T, accessKey, secret string, payload []byte, service string) *http.Request {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	payloadSum := sha256.Sum256(payload)
	payloadHash := fmt.Sprintf("%x", payloadSum[:])
	request := httptest.NewRequest(http.MethodPut, "http://storage.example/s3/bucket/object", bytes.NewReader(payload))
	request.Header.Set("X-Amz-Date", date)
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	canonical := strings.Join([]string{request.Method, canonicalPath(request, Forwarded{}), canonicalQuery(request.URL), canonicalHeaders(request, signedHeaders, Forwarded{}), strings.Join(signedHeaders, ";"), payloadHash}, "\n")
	scope := shortDate + "/us-east-1/" + service + "/aws4_request"
	signature := hashHMACHex(derive(secret, shortDate, "us-east-1", service), "AWS4-HMAC-SHA256\n"+date+"\n"+scope+"\n"+hashHex(canonical))
	request.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential="+accessKey+"/"+scope+", SignedHeaders="+strings.Join(signedHeaders, ";")+", Signature="+signature)
	return request
}

func signedPresignedRequest(t *testing.T, accessKey, secret string, payload []byte, headers http.Header) *http.Request {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	payloadSum := sha256.Sum256(payload)
	payloadHash := fmt.Sprintf("%x", payloadSum[:])
	values := url.Values{
		"X-Amz-Algorithm":     {"AWS4-HMAC-SHA256"},
		"X-Amz-Credential":    {accessKey + "/" + shortDate + "/us-east-1/s3/aws4_request"},
		"X-Amz-Date":          {date},
		"X-Amz-Expires":       {"60"},
		"X-Amz-SignedHeaders": {"host"},
	}
	request := httptest.NewRequest(http.MethodPut, "http://storage.example/s3/bucket/object?"+values.Encode(), bytes.NewReader(payload))
	request.Header = make(http.Header)
	for name, entries := range headers {
		request.Header[name] = append([]string(nil), entries...)
	}
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	canonical := strings.Join([]string{request.Method, canonicalPath(request, Forwarded{}), canonicalQuery(request.URL), canonicalHeaders(request, []string{"host"}, Forwarded{}), "host", payloadHash}, "\n")
	scope := shortDate + "/us-east-1/s3/aws4_request"
	values.Set("X-Amz-Signature", hashHMACHex(derive(secret, shortDate, "us-east-1", "s3"), "AWS4-HMAC-SHA256\n"+date+"\n"+scope+"\n"+hashHex(canonical)))
	request.URL.RawQuery = values.Encode()
	return request
}

func TestVerifyPostPolicyFields(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	credential := accessKey + "/" + now.Format("20060102") + "/us-east-1/s3/aws4_request"
	document := map[string]any{
		"expiration": now.Add(5 * time.Minute).Format(time.RFC3339),
		"conditions": []any{
			map[string]any{"bucket": "signed-bucket"},
			[]any{"starts-with", "$key", "uploads/"},
			map[string]any{"x-amz-algorithm": "AWS4-HMAC-SHA256"},
			map[string]any{"x-amz-credential": credential},
			map[string]any{"x-amz-date": date},
			map[string]any{"content-type": "text/plain"},
			[]any{"content-length-range", 1, 32},
		},
	}
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	policy := base64.StdEncoding.EncodeToString(raw)
	signature := hashHMACHex(derive(secret, now.Format("20060102"), "us-east-1", "s3"), policy)
	fields := map[string]string{
		"bucket":           "signed-bucket",
		"key":              "uploads/object.txt",
		"content-type":     "text/plain",
		"x-amz-algorithm":  "AWS4-HMAC-SHA256",
		"x-amz-credential": credential,
		"x-amz-date":       date,
		"policy":           policy,
		"x-amz-signature":  signature,
	}
	if err := VerifyPostPolicyFields(policy, credential, signature, accessKey, secret, fields, 12, now); err != nil {
		t.Fatalf("VerifyPostPolicyFields() = %v", err)
	}
	tampered := cloneStringMap(fields)
	tampered["key"] = "other/object.txt"
	if err := VerifyPostPolicyFields(policy, credential, signature, accessKey, secret, tampered, 12, now); err == nil {
		t.Fatal("VerifyPostPolicyFields() accepted a key outside the signed prefix")
	}
	if err := VerifyPostPolicyFields(policy, credential, signature, accessKey, secret, fields, 64, now); err == nil {
		t.Fatal("VerifyPostPolicyFields() accepted a file outside content-length-range")
	}
	if err := VerifyPostPolicyFields(policy, credential, signature, accessKey, secret, fields, 12, now.Add(10*time.Minute)); err == nil {
		t.Fatal("VerifyPostPolicyFields() accepted an expired policy")
	}
}

func cloneStringMap(input map[string]string) map[string]string {
	result := make(map[string]string, len(input))
	for key, value := range input {
		result[key] = value
	}
	return result
}

func hashHMACHex(key []byte, value string) string {
	return fmt.Sprintf("%x", hmacBytes(key, value))
}

// A gateway that strips the public path prefix and terminates the client's host must not break
// the signature: the verifier rebuilds the canonical request from what the client signed.
func TestVerifyForwardedRebuildsClientPathAndHost(t *testing.T) {
	const accessKey = "test-access"
	const secret = "test-secret"
	now := time.Now().UTC().Truncate(time.Second)
	date := now.Format("20060102T150405Z")
	shortDate := now.Format("20060102")
	// What the client signed: the public URL on the gateway.
	client := httptest.NewRequest(http.MethodGet, "http://gateway.example/p/proja/storage/v1/s3/bucket/a%20b.txt?list-type=2", nil)
	client.Header.Set("X-Amz-Date", date)
	client.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	signed := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	canonical := strings.Join([]string{client.Method, canonicalPath(client, Forwarded{}), canonicalQuery(client.URL), canonicalHeaders(client, signed, Forwarded{}), strings.Join(signed, ";"), "UNSIGNED-PAYLOAD"}, "\n")
	scope := shortDate + "/us-east-1/s3/aws4_request"
	signature := hashHMACHex(derive(secret, shortDate, "us-east-1", "s3"), "AWS4-HMAC-SHA256\n"+date+"\n"+scope+"\n"+hashHex(canonical))
	authorization := "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope + ", SignedHeaders=" + strings.Join(signed, ";") + ", Signature=" + signature

	// What the service receives: prefix stripped, Host replaced, the client's host in a header.
	arrived := httptest.NewRequest(http.MethodGet, "http://storage.internal:5000/s3/bucket/a%20b.txt?list-type=2", nil)
	arrived.Header.Set("Authorization", authorization)
	arrived.Header.Set("X-Amz-Date", date)
	arrived.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	arrived.Header.Set("X-Forwarded-Prefix", "/p/proja/storage/v1")
	arrived.Header.Set("X-Original-Host", "gateway.example")

	if err := Verify(arrived, accessKey, secret); err == nil {
		t.Fatal("Verify() without the forwarded values accepted a request whose path and host changed")
	}
	forwarded := Forwarded{PathPrefix: arrived.Header.Get("X-Forwarded-Prefix"), Host: arrived.Header.Get("X-Original-Host")}
	if err := VerifyForwarded(arrived, accessKey, secret, forwarded); err != nil {
		t.Fatalf("VerifyForwarded() = %v", err)
	}
	if err := VerifyForwarded(arrived, accessKey, secret, Forwarded{PathPrefix: "/p/projb/storage/v1", Host: forwarded.Host}); err == nil {
		t.Fatal("VerifyForwarded() accepted a prefix the client did not sign")
	}
	// A request that was not rewritten verifies with and without the (empty) forwarded values.
	if err := VerifyForwarded(client, accessKey, secret, Forwarded{}); err == nil {
		t.Fatal("the client request lacks the Authorization header and must not verify")
	}
}
