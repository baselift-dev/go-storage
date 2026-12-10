package s3auth

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

var ErrInvalidSignature = errors.New("invalid AWS Signature Version 4 request")

const (
	// ServiceS3 is the ordinary S3 Protocol scope. Keep Verify's historical
	// default pinned to this value so an S3 request cannot be replayed against
	// another SigV4 API.
	ServiceS3 = "s3"
	// ServiceS3Vectors is the distinct AWS SigV4 scope required by the native
	// Storage Vector API.
	ServiceS3Vectors = "s3vectors"

	streamingPayload        = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	streamingTrailerPayload = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	emptyPayloadHash        = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	defaultClockSkew        = 15 * time.Minute
	maxPostPolicySize       = 20 << 10
	maxAWSChunkSize         = 8 << 20
	maxAWSChunkHeader       = 4 << 10
	maxAWSTrailerSize       = 16 << 10
)

// Forwarded describes what a reverse proxy changed between the client and this
// service. SigV4 signs the path and the host the client used; when a gateway
// strips a path prefix (for example /p/<project>/storage/v1) or the client's
// host only survives in a header, the canonical request has to be rebuilt from
// these values. Zero values mean the request arrived unchanged.
type Forwarded struct {
	// PathPrefix was removed from the request path by the proxy; it is put back
	// in front of the path for the canonical URI. Empty when nothing was stripped.
	PathPrefix string
	// Host is the host the client addressed (the signed "host" header). Empty
	// means the request's own Host header.
	Host string
}

// Verify implements header-based AWS SigV4 for the ordinary S3 service scope.
// It remains the compatibility entrypoint for all existing S3 routes.
func Verify(r *http.Request, accessKey, secret string) error {
	return VerifyForService(r, accessKey, secret, ServiceS3)
}

// VerifyForwarded is Verify for a request that came through a proxy that
// rewrote its path or host (see Forwarded).
func VerifyForwarded(r *http.Request, accessKey, secret string, forwarded Forwarded) error {
	return verifyForService(r, accessKey, secret, ServiceS3, forwarded)
}

// VerifyForService verifies a header or presigned SigV4 request for exactly
// one AWS service scope. Requiring the scope prevents a valid S3 signature
// from authorizing the distinct S3 Vectors API (and vice versa).
func VerifyForService(r *http.Request, accessKey, secret, service string) error {
	return verifyForService(r, accessKey, secret, service, Forwarded{})
}

// VerifyForServiceForwarded is VerifyForService for a request that came through
// a proxy that rewrote its path or host (see Forwarded).
func VerifyForServiceForwarded(r *http.Request, accessKey, secret, service string, forwarded Forwarded) error {
	return verifyForService(r, accessKey, secret, service, forwarded)
}

func verifyForService(r *http.Request, accessKey, secret, service string, forwarded Forwarded) error {
	if r == nil || accessKey == "" || secret == "" || service == "" {
		return ErrInvalidSignature
	}
	authorization := r.Header.Get("Authorization")
	// A query-signed request remains a presigned request when an intermediary
	// injects an unrelated Authorization header. Native Storage only gives an
	// AWS4 Authorization header precedence; Bearer/Basic headers are ignored
	// when X-Amz-Credential selects query authentication. The query signature
	// still authenticates every operation-changing x-amz-* header.
	if !strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 ") && r.URL.Query().Get("X-Amz-Credential") != "" {
		return verifyPresignedAtForService(r, accessKey, secret, service, time.Now().UTC(), forwarded)
	}
	if !strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 ") {
		return ErrInvalidSignature
	}
	fields := map[string]string{}
	for _, item := range strings.Split(strings.TrimPrefix(authorization, "AWS4-HMAC-SHA256 "), ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
		if len(parts) == 2 {
			fields[parts[0]] = parts[1]
		}
	}
	credential := strings.Split(fields["Credential"], "/")
	if !validCredentialScopeForService(credential, accessKey, service) || !validHexSignature(fields["Signature"]) {
		return ErrInvalidSignature
	}
	signedHeaders := strings.Split(fields["SignedHeaders"], ";")
	if !validSignedHeaders(signedHeaders) || !allRequiredHeadersSigned(r, signedHeaders) {
		return ErrInvalidSignature
	}
	date := r.Header.Get("X-Amz-Date")
	if date == "" {
		date = r.Header.Get("Date")
	}
	if len(date) < 8 || date[:8] != credential[1] || !ValidateTime(date, time.Now().UTC(), defaultClockSkew) {
		return ErrInvalidSignature
	}
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	if !validPayloadHash(payloadHash) {
		return ErrInvalidSignature
	}
	canonical := strings.Join([]string{r.Method, canonicalPath(r, forwarded), canonicalQuery(r.URL), canonicalHeaders(r, signedHeaders, forwarded), strings.Join(signedHeaders, ";"), payloadHash}, "\n")
	scope := strings.Join(credential[1:], "/")
	stringToSign := "AWS4-HMAC-SHA256\n" + date + "\n" + scope + "\n" + hashHex(canonical)
	key := derive(secret, credential[1], credential[2], credential[3])
	if !equalHexHMAC(fields["Signature"], hmacBytes(key, stringToSign)) {
		return ErrInvalidSignature
	}
	if isLiteralPayloadHash(payloadHash) {
		if err := attachPayloadVerifier(r, payloadHash); err != nil {
			return err
		}
	}
	return nil
}

// AccessKey returns the SigV4 credential identifier without authenticating it.
// Callers must always follow it with Verify; it exists for credential stores
// that select a secret by access key.
func AccessKey(r *http.Request) string {
	authorization := r.Header.Get("Authorization")
	if strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 ") {
		for _, part := range strings.Split(authorization, ",") {
			part = strings.TrimSpace(part)
			if index := strings.Index(part, "Credential="); index >= 0 {
				return strings.SplitN(part[index+len("Credential="):], "/", 2)[0]
			}
		}
		return ""
	}
	if credential := r.URL.Query().Get("X-Amz-Credential"); credential != "" {
		return strings.SplitN(credential, "/", 2)[0]
	}
	for _, part := range strings.Split(authorization, ",") {
		part = strings.TrimSpace(part)
		if index := strings.Index(part, "Credential="); index >= 0 {
			return strings.SplitN(part[index+len("Credential="):], "/", 2)[0]
		}
	}
	return ""
}

func verifyPresigned(r *http.Request, accessKey, secret string) error {
	return verifyPresignedAt(r, accessKey, secret, time.Now().UTC())
}

func verifyPresignedAt(r *http.Request, accessKey, secret string, now time.Time) error {
	return verifyPresignedAtForService(r, accessKey, secret, ServiceS3, now, Forwarded{})
}

func verifyPresignedAtForService(r *http.Request, accessKey, secret, service string, now time.Time, forwarded Forwarded) error {
	query := r.URL.Query()
	if query.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
		return ErrInvalidSignature
	}
	credential := strings.Split(query.Get("X-Amz-Credential"), "/")
	signature := query.Get("X-Amz-Signature")
	signedHeaders := strings.Split(query.Get("X-Amz-SignedHeaders"), ";")
	date := query.Get("X-Amz-Date")
	if !validCredentialScopeForService(credential, accessKey, service) || !validHexSignature(signature) || !validSignedHeaders(signedHeaders) || !allRequiredHeadersSigned(r, signedHeaders) || len(date) < 8 || date[:8] != credential[1] {
		return ErrInvalidSignature
	}
	expires, err := strconv.ParseInt(query.Get("X-Amz-Expires"), 10, 64)
	if err != nil || expires < 1 || expires > 604800 {
		return ErrInvalidSignature
	}
	signedAt, err := time.Parse("20060102T150405Z", date)
	if err != nil || now.Before(signedAt.Add(-defaultClockSkew)) || now.After(signedAt.Add(time.Duration(expires)*time.Second)) {
		return ErrInvalidSignature
	}
	values := r.URL.Query()
	values.Del("X-Amz-Signature")
	canonicalQuery := canonicalQuery(&url.URL{RawQuery: values.Encode()})
	payloadHash := r.Header.Get("X-Amz-Content-Sha256")
	if payloadHash == "" {
		payloadHash = "UNSIGNED-PAYLOAD"
	}
	if !validPayloadHash(payloadHash) {
		return ErrInvalidSignature
	}
	canonical := strings.Join([]string{r.Method, canonicalPath(r, forwarded), canonicalQuery, canonicalHeaders(r, signedHeaders, forwarded), strings.Join(signedHeaders, ";"), payloadHash}, "\n")
	scope := strings.Join(credential[1:], "/")
	stringToSign := "AWS4-HMAC-SHA256\n" + date + "\n" + scope + "\n" + hashHex(canonical)
	key := derive(secret, credential[1], credential[2], credential[3])
	if !equalHexHMAC(signature, hmacBytes(key, stringToSign)) {
		return ErrInvalidSignature
	}
	if isLiteralPayloadHash(payloadHash) {
		if err := attachPayloadVerifier(r, payloadHash); err != nil {
			return err
		}
	}
	return nil
}

func validCredentialScope(credential []string, accessKey string) bool {
	return validCredentialScopeForService(credential, accessKey, ServiceS3)
}

func validCredentialScopeForService(credential []string, accessKey, service string) bool {
	return len(credential) == 5 && credential[0] == accessKey &&
		len(credential[1]) == 8 && credential[2] != "" &&
		credential[3] == service && credential[4] == "aws4_request"
}

func validSignedHeaders(headers []string) bool {
	if len(headers) == 0 || headers[0] == "" {
		return false
	}
	hasHost := false
	previous := ""
	for _, header := range headers {
		if header == "" || header != strings.ToLower(header) || strings.TrimSpace(header) != header || strings.ContainsAny(header, "\r\n:;") || previous >= header {
			return false
		}
		if header == "host" {
			hasHost = true
		}
		previous = header
	}
	return hasHost
}

// allRequiredHeadersSigned prevents a presigned or header-signed PUT from
// being repurposed after signing by adding an operation-changing x-amz-* header
// such as x-amz-copy-source. AWS permits x-amz-content-sha256 to be omitted
// from SignedHeaders because its value is already the canonical payload hash;
// every other x-amz-* request header must be covered by the signature.
func allRequiredHeadersSigned(r *http.Request, signedHeaders []string) bool {
	signed := make(map[string]struct{}, len(signedHeaders))
	for _, header := range signedHeaders {
		signed[header] = struct{}{}
	}
	for header := range r.Header {
		header = strings.ToLower(header)
		if !strings.HasPrefix(header, "x-amz-") || header == "x-amz-content-sha256" {
			continue
		}
		if _, ok := signed[header]; !ok {
			return false
		}
	}
	return true
}

func validHexSignature(signature string) bool {
	if len(signature) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(signature)
	return err == nil
}

func equalHexHMAC(signature string, expected []byte) bool {
	decoded, err := hex.DecodeString(signature)
	return err == nil && hmac.Equal(decoded, expected)
}

func validPayloadHash(value string) bool {
	return value == "UNSIGNED-PAYLOAD" || value == streamingPayload || value == streamingTrailerPayload || isLiteralPayloadHash(value)
}

func isLiteralPayloadHash(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func attachPayloadVerifier(r *http.Request, expected string) error {
	if r.Body == nil || r.ContentLength == 0 {
		if !strings.EqualFold(expected, emptyPayloadHash) {
			return ErrInvalidSignature
		}
		return nil
	}
	r.Body = &payloadVerifyingReadCloser{
		ReadCloser: r.Body,
		hasher:     sha256.New(),
		expected:   strings.ToLower(expected),
		remaining:  r.ContentLength,
	}
	return nil
}

type payloadVerifyingReadCloser struct {
	io.ReadCloser
	hasher    hash.Hash
	expected  string
	remaining int64
	done      bool
}

func (r *payloadVerifyingReadCloser) Read(buffer []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	n, err := r.ReadCloser.Read(buffer)
	if n > 0 {
		_, _ = r.hasher.Write(buffer[:n])
		if r.remaining >= 0 {
			r.remaining -= int64(n)
		}
	}
	finished := errors.Is(err, io.EOF) || r.remaining == 0
	if !finished {
		return n, err
	}
	r.done = true
	if hex.EncodeToString(r.hasher.Sum(nil)) != r.expected {
		// Do not expose the final bytes together with the error. Some object
		// clients use io.ReadFull and discard a Reader error when the requested
		// buffer was filled, which could otherwise publish a tampered exact-size
		// object. Returning zero here makes the backend observe a short/erroring
		// stream and abort its in-flight write.
		return 0, ErrInvalidSignature
	}
	if n > 0 {
		return n, nil
	}
	return 0, io.EOF
}

// DecodeAWSChunkedReader verifies the chained chunk signatures emitted by the
// AWS streaming SigV4 protocol while the body is consumed. At most one
// bounded chunk is retained in memory. This matters for SDK uploads: buffering
// the entire decoded object here would make a valid large S3 request capable
// of exhausting the API process before the storage limit is applied.
//
// The returned length is the decoded content length advertised by the client,
// or -1 when the optional header was omitted. Signature and framing failures
// are returned from Read, allowing an object backend to abort its in-flight
// write without publishing a partial object.
func DecodeAWSChunkedReader(r *http.Request, secret string) (io.ReadCloser, int64, error) {
	payloadMode := r.Header.Get("X-Amz-Content-Sha256")
	if payloadMode != streamingPayload && payloadMode != streamingTrailerPayload {
		return nil, -1, fmt.Errorf("unsupported streaming payload mode")
	}
	fields := parseAuthorization(r.Header.Get("Authorization"))
	credential := strings.Split(fields["Credential"], "/")
	if len(credential) != 5 || fields["Signature"] == "" {
		return nil, -1, ErrInvalidSignature
	}
	date := r.Header.Get("X-Amz-Date")
	if date == "" {
		return nil, -1, ErrInvalidSignature
	}
	decodedLength := int64(-1)
	if value := strings.TrimSpace(r.Header.Get("X-Amz-Decoded-Content-Length")); value != "" {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || parsed < 0 {
			return nil, -1, fmt.Errorf("invalid decoded content length")
		}
		decodedLength = parsed
	}
	scope := strings.Join(credential[1:], "/")
	key := derive(secret, credential[1], credential[2], credential[3])
	return &awsChunkedReader{
		body:            r.Body,
		reader:          bufio.NewReaderSize(r.Body, maxAWSChunkHeader),
		payloadMode:     payloadMode,
		date:            date,
		scope:           scope,
		key:             key,
		previous:        strings.ToLower(fields["Signature"]),
		expectedDecoded: decodedLength,
	}, decodedLength, nil
}

// DecodeAWSChunked is retained for callers that explicitly need a byte slice.
// HTTP upload handlers should use DecodeAWSChunkedReader instead.
func DecodeAWSChunked(r *http.Request, secret string) ([]byte, error) {
	reader, _, err := DecodeAWSChunkedReader(r, secret)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	return io.ReadAll(reader)
}

type awsChunkedReader struct {
	body            io.ReadCloser
	reader          *bufio.Reader
	payloadMode     string
	date            string
	scope           string
	key             []byte
	previous        string
	current         *bytes.Reader
	expectedDecoded int64
	decoded         int64
	finished        bool
	terminalErr     error
}

func (r *awsChunkedReader) Read(destination []byte) (int, error) {
	if len(destination) == 0 {
		return 0, nil
	}
	for {
		if r.current != nil && r.current.Len() > 0 {
			n, err := r.current.Read(destination)
			if errors.Is(err, io.EOF) && n > 0 {
				err = nil
			}
			return n, err
		}
		if r.finished {
			if r.terminalErr != nil {
				err := r.terminalErr
				r.terminalErr = nil
				return 0, err
			}
			return 0, io.EOF
		}
		if err := r.readChunk(); err != nil {
			r.finished = true
			r.terminalErr = err
			continue
		}
	}
}

func (r *awsChunkedReader) Close() error { return r.body.Close() }

func (r *awsChunkedReader) readChunk() error {
	chunk, terminal, err := r.readFrame()
	if err != nil {
		return err
	}
	if terminal {
		if r.expectedDecoded >= 0 && r.decoded != r.expectedDecoded {
			return fmt.Errorf("decoded content length mismatch")
		}
		r.finished = true
		return nil
	}
	r.decoded += int64(len(chunk))
	if r.expectedDecoded >= 0 && r.decoded > r.expectedDecoded {
		return fmt.Errorf("decoded content length exceeds declared length")
	}
	if r.expectedDecoded >= 0 && r.decoded == r.expectedDecoded {
		// Verify the terminal frame before exposing the last decoded bytes.
		// Object backends commonly read exactly Content-Length bytes and never
		// ask the reader for EOF; deferring terminal verification would let a
		// truncated or forged terminal frame be published as a valid object.
		_, terminal, err = r.readFrame()
		if err != nil {
			return err
		}
		if !terminal {
			return fmt.Errorf("decoded content length exceeds declared length")
		}
		r.finished = true
	}
	r.current = bytes.NewReader(chunk)
	return nil
}

// readFrame consumes and authenticates exactly one AWS streaming frame. It
// does not expose data to callers; readChunk decides when it is safe to make a
// verified frame visible.
func (r *awsChunkedReader) readFrame() ([]byte, bool, error) {
	line, err := readBoundedCRLFLine(r.reader, maxAWSChunkHeader)
	if err != nil {
		return nil, false, fmt.Errorf("read aws chunk header: %w", err)
	}
	pieces := strings.Split(line, ";chunk-signature=")
	if len(pieces) != 2 || !validHexSignature(pieces[1]) {
		return nil, false, fmt.Errorf("invalid aws chunk header")
	}
	length, err := strconv.ParseInt(pieces[0], 16, 64)
	if err != nil || length < 0 || length > maxAWSChunkSize {
		return nil, false, fmt.Errorf("invalid aws chunk length")
	}
	chunk := make([]byte, int(length))
	if _, err := io.ReadFull(r.reader, chunk); err != nil {
		return nil, false, fmt.Errorf("read aws chunk: %w", err)
	}
	// A regular (including the non-trailer zero) chunk is followed by CRLF.
	// In trailer mode the trailer block starts immediately after the terminal
	// chunk header, as specified by SigV4 streaming framing.
	if length > 0 || r.payloadMode != streamingTrailerPayload {
		terminator := make([]byte, 2)
		if _, err := io.ReadFull(r.reader, terminator); err != nil || !bytes.Equal(terminator, []byte("\r\n")) {
			return nil, false, fmt.Errorf("invalid aws chunk terminator")
		}
	}
	payloadDigest := sha256.Sum256(chunk)
	stringToSign := strings.Join([]string{"AWS4-HMAC-SHA256-PAYLOAD", r.date, r.scope, r.previous, emptyPayloadHash, hex.EncodeToString(payloadDigest[:])}, "\n")
	expected := hmacBytes(r.key, stringToSign)
	provided, err := hex.DecodeString(pieces[1])
	if err != nil || !hmac.Equal(expected, provided) {
		return nil, false, ErrInvalidSignature
	}
	r.previous = strings.ToLower(pieces[1])
	if length == 0 {
		if r.payloadMode == streamingTrailerPayload {
			if err := r.readTrailers(); err != nil {
				return nil, false, err
			}
		}
		return nil, true, nil
	}
	return chunk, false, nil
}

func (r *awsChunkedReader) readTrailers() error {
	total := 0
	count := 0
	for {
		line, err := readBoundedCRLFLine(r.reader, maxAWSTrailerSize-total)
		if err != nil {
			return fmt.Errorf("read aws streaming trailer: %w", err)
		}
		total += len(line) + 2
		if total > maxAWSTrailerSize {
			return fmt.Errorf("aws streaming trailer is too large")
		}
		if line == "" {
			if count == 0 {
				return fmt.Errorf("missing aws streaming trailer")
			}
			return nil
		}
		if !strings.Contains(line, ":") || strings.ContainsAny(line, "\r\n") {
			return fmt.Errorf("invalid aws streaming trailer")
		}
		count++
	}
}

func readBoundedCRLFLine(reader *bufio.Reader, limit int) (string, error) {
	if limit < 2 {
		return "", fmt.Errorf("line is too large")
	}
	var output []byte
	for {
		fragment, prefix, err := reader.ReadLine()
		if err != nil {
			return "", err
		}
		if len(output)+len(fragment)+2 > limit {
			return "", fmt.Errorf("line is too large")
		}
		output = append(output, fragment...)
		if !prefix {
			break
		}
	}
	return string(output), nil
}

func parseAuthorization(authorization string) map[string]string {
	fields := map[string]string{}
	if !strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 ") {
		return fields
	}
	for _, item := range strings.Split(strings.TrimPrefix(authorization, "AWS4-HMAC-SHA256 "), ",") {
		parts := strings.SplitN(strings.TrimSpace(item), "=", 2)
		if len(parts) == 2 {
			fields[parts[0]] = parts[1]
		}
	}
	return fields
}

func canonicalPath(r *http.Request, forwarded Forwarded) string {
	path := r.URL.EscapedPath()
	if path == "" {
		path = "/"
	}
	if forwarded.PathPrefix != "" {
		// The client signed the path it sent to the proxy; the prefix is already
		// an escaped path so the two halves can be joined as they are.
		path = strings.TrimRight(forwarded.PathPrefix, "/") + path
	}
	return path
}
func canonicalQuery(u *url.URL) string {
	values := u.Query()
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	items := []string{}
	for _, key := range keys {
		vals := values[key]
		sort.Strings(vals)
		for _, value := range vals {
			items = append(items, escape(key)+"="+escape(value))
		}
	}
	return strings.Join(items, "&")
}
func escape(value string) string {
	return strings.ReplaceAll(strings.ReplaceAll(url.QueryEscape(value), "+", "%20"), "%7E", "~")
}
func canonicalHeaders(r *http.Request, names []string, forwarded Forwarded) string {
	var out strings.Builder
	for _, name := range names {
		key := http.CanonicalHeaderKey(name)
		value := r.Header.Get(key)
		if strings.EqualFold(name, "host") {
			value = r.Host
			if forwarded.Host != "" {
				value = forwarded.Host
			}
		} else if strings.EqualFold(name, "content-length") && value == "" && r.ContentLength >= 0 {
			// net/http represents Content-Length on Request.ContentLength rather
			// than in Header. AWS SDKs may sign it, so canonicalization must use
			// the wire value instead of treating that signed header as empty.
			value = strconv.FormatInt(r.ContentLength, 10)
		}
		out.WriteString(strings.ToLower(name))
		out.WriteByte(':')
		out.WriteString(strings.Join(strings.Fields(value), " "))
		out.WriteByte('\n')
	}
	return out.String()
}
func hmacBytes(key []byte, value string) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(value))
	return h.Sum(nil)
}
func derive(secret, date, region, service string) []byte {
	return hmacBytes(hmacBytes(hmacBytes(hmacBytes([]byte("AWS4"+secret), date), region), service), "aws4_request")
}
func hashHex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// VerifyPostPolicy verifies the signature, credential scope and expiration of
// a SigV4 multipart POST policy. Callers accepting an upload must use
// VerifyPostPolicyFields as well so the signed bucket/key/metadata conditions
// are enforced against the submitted form.
func VerifyPostPolicy(policy, credential, signature, accessKey, secret string) error {
	return verifyPostPolicyAt(policy, credential, signature, accessKey, secret, nil, -1, time.Now().UTC(), false)
}

// VerifyPostPolicyFields verifies the signed policy and every submitted form
// field. fields should omit the file body; contentLength is the file size.
func VerifyPostPolicyFields(policy, credential, signature, accessKey, secret string, fields map[string]string, contentLength int64, now time.Time) error {
	return verifyPostPolicyAt(policy, credential, signature, accessKey, secret, fields, contentLength, now.UTC(), true)
}

func verifyPostPolicyAt(policy, credential, signature, accessKey, secret string, fields map[string]string, contentLength int64, now time.Time, requireFields bool) error {
	parts := strings.Split(credential, "/")
	if !validCredentialScope(parts, accessKey) || !validHexSignature(signature) || policy == "" || len(policy) > base64.StdEncoding.EncodedLen(maxPostPolicySize) {
		return ErrInvalidSignature
	}
	key := derive(secret, parts[1], parts[2], parts[3])
	if !equalHexHMAC(signature, hmacBytes(key, policy)) {
		return ErrInvalidSignature
	}
	raw, err := base64.StdEncoding.DecodeString(policy)
	if err != nil || len(raw) == 0 || len(raw) > maxPostPolicySize {
		return ErrInvalidSignature
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var document struct {
		Expiration string `json:"expiration"`
		Conditions []any  `json:"conditions"`
	}
	if err := decoder.Decode(&document); err != nil {
		return ErrInvalidSignature
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return ErrInvalidSignature
	}
	expires, err := time.Parse(time.RFC3339, document.Expiration)
	if err != nil || !now.Before(expires) || len(document.Conditions) == 0 {
		return ErrInvalidSignature
	}
	if !requireFields {
		return nil
	}
	if contentLength < 0 || fields == nil {
		return ErrInvalidSignature
	}
	normalized, ok := normalizePostFields(fields)
	if !ok || normalized["x-amz-credential"] != credential || normalized["x-amz-algorithm"] != "AWS4-HMAC-SHA256" {
		return ErrInvalidSignature
	}
	if signedAt, err := time.Parse("20060102T150405Z", normalized["x-amz-date"]); err != nil || signedAt.Format("20060102") != parts[1] || now.Before(signedAt.Add(-defaultClockSkew)) {
		return ErrInvalidSignature
	}
	conditioned := make(map[string]bool)
	for _, condition := range document.Conditions {
		if err := enforcePostCondition(condition, normalized, contentLength, conditioned); err != nil {
			return ErrInvalidSignature
		}
	}
	for _, required := range []string{"bucket", "key", "x-amz-algorithm", "x-amz-credential", "x-amz-date"} {
		if normalized[required] == "" || !conditioned[required] {
			return ErrInvalidSignature
		}
	}
	for field := range normalized {
		if field == "policy" || field == "x-amz-signature" || strings.HasPrefix(field, "x-ignore-") {
			continue
		}
		if !conditioned[field] {
			return ErrInvalidSignature
		}
	}
	return nil
}

func normalizePostFields(fields map[string]string) (map[string]string, bool) {
	result := make(map[string]string, len(fields))
	for name, value := range fields {
		name = strings.ToLower(strings.TrimSpace(name))
		if name == "" || strings.ContainsAny(name, "\r\n:") {
			return nil, false
		}
		if _, duplicate := result[name]; duplicate {
			return nil, false
		}
		result[name] = value
	}
	return result, true
}

func enforcePostCondition(condition any, fields map[string]string, contentLength int64, conditioned map[string]bool) error {
	switch value := condition.(type) {
	case map[string]any:
		if len(value) == 0 {
			return ErrInvalidSignature
		}
		for name, expected := range value {
			name = strings.ToLower(name)
			text, ok := expected.(string)
			if !ok || fields[name] != text {
				return ErrInvalidSignature
			}
			conditioned[name] = true
		}
		return nil
	case []any:
		if len(value) != 3 {
			return ErrInvalidSignature
		}
		operator, ok := value[0].(string)
		if !ok {
			return ErrInvalidSignature
		}
		if operator == "content-length-range" {
			minimum, minOK := postPolicyInteger(value[1])
			maximum, maxOK := postPolicyInteger(value[2])
			if !minOK || !maxOK || minimum < 0 || maximum < minimum || contentLength < minimum || contentLength > maximum {
				return ErrInvalidSignature
			}
			return nil
		}
		field, ok := value[1].(string)
		if !ok || !strings.HasPrefix(field, "$") {
			return ErrInvalidSignature
		}
		field = strings.ToLower(strings.TrimPrefix(field, "$"))
		expected, ok := value[2].(string)
		if !ok {
			return ErrInvalidSignature
		}
		actual, present := fields[field]
		if !present || operator == "eq" && actual != expected || operator == "starts-with" && !strings.HasPrefix(actual, expected) || operator != "eq" && operator != "starts-with" {
			return ErrInvalidSignature
		}
		conditioned[field] = true
		return nil
	default:
		return ErrInvalidSignature
	}
}

func postPolicyInteger(value any) (int64, bool) {
	var text string
	switch value := value.(type) {
	case json.Number:
		text = value.String()
	case float64:
		text = strconv.FormatFloat(value, 'f', -1, 64)
	default:
		return 0, false
	}
	parsed, err := strconv.ParseInt(text, 10, 64)
	return parsed, err == nil
}

// ValidateTime is deliberately separate so test environments may use a clock
// skew without weakening signature verification.
func ValidateTime(value string, now time.Time, skew time.Duration) bool {
	parsed, err := time.Parse("20060102T150405Z", value)
	return err == nil && parsed.Add(-skew).Before(now) && parsed.Add(skew).After(now)
}
