package blob

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/s3auth"
)

// This is a code-only SDK interoperability diagnostic, not a real MinIO
// availability test or evidence that an intermittent backend denial is fixed.
// The actual production S3Store/MinIO signer talks HTTP to an independent
// verifier, with explicit fixture credentials and no external service access.
func TestS3StorePutSignedChunkBoundaries(t *testing.T) {
	const (
		accessKey = "signed-put-fixture-access"
		secretKey = "signed-put-fixture-secret-not-a-real-credential"
		bucket    = "signed-put-fixture"
	)
	type upload struct {
		key     string
		data    []byte
		maxRead int
	}
	var uploads []upload
	for _, size := range []int{65535, 65536, 65537} {
		for _, maxRead := range []int{1, 257, 65536} {
			data := make([]byte, size)
			for i := range data {
				data[i] = byte((i*131 + i/251 + maxRead) % 256)
			}
			uploads = append(uploads, upload{
				key:  fmt.Sprintf("size-%d/read-%d/object.bin", size, maxRead),
				data: data, maxRead: maxRead,
			})
		}
	}
	for _, concurrent := range []bool{false, true} {
		t.Run(fmt.Sprintf("concurrent=%t", concurrent), func(t *testing.T) {
			// Fully initialize expected data before requests start; only the
			// request-count map needs synchronization across server handlers.
			expected := make(map[string]upload, len(uploads))
			for _, item := range uploads {
				expected["/"+bucket+"/"+item.key] = item
			}
			var mu sync.Mutex
			seen := make(map[string]int)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				item, ok := expected[r.URL.Path]
				if !ok || r.Method != http.MethodPut || r.URL.RawQuery != "" {
					t.Errorf("unexpected SDK request: %s %s", r.Method, r.URL)
					http.Error(w, "unexpected request", http.StatusBadRequest)
					return
				}
				mu.Lock()
				seen[r.URL.Path]++
				mu.Unlock()
				if err := verifySignedSDKPut(r, accessKey, secretKey, item.data); err != nil {
					t.Errorf("%s: %v", r.URL.Path, err)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusForbidden)
					_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>fixture signature verification failed</Message></Error>")
					return
				}
				if got := r.Header.Get("X-Amz-Meta-Fixture"); got != "signed-put" {
					t.Errorf("metadata = %q, want signed-put", got)
				}
				w.Header().Set("ETag", `"fixture-etag"`)
				w.WriteHeader(http.StatusOK)
			}))
			defer server.Close()
			store, err := NewS3(config.Config{
				StorageS3Endpoint: server.URL, StorageS3Region: "us-east-1",
				StorageS3Bucket: bucket, AWSAccessKeyID: accessKey, AWSSecretAccessKey: secretKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			run := func(item upload) {
				reader := &signedPutFragmentReader{data: item.data, maxRead: item.maxRead}
				etag, err := store.Put(t.Context(), item.key, reader, int64(len(item.data)), "application/octet-stream", map[string]string{"fixture": "signed-put"})
				if err != nil || etag != "fixture-etag" {
					t.Errorf("Put(%s) = (%q, %v)", item.key, etag, err)
				}
			}
			var wg sync.WaitGroup
			start := make(chan struct{})
			for _, item := range uploads {
				if concurrent {
					wg.Add(1)
					go func(item upload) {
						defer wg.Done()
						<-start
						run(item)
					}(item)
				} else {
					run(item)
				}
			}
			close(start)
			wg.Wait()
			mu.Lock()
			defer mu.Unlock()
			for path := range expected {
				if seen[path] != 1 {
					t.Errorf("request count for %s = %d, want 1 (no retries)", path, seen[path])
				}
			}
		})
	}
}

// Deliberately only implements io.Reader, not Seeker, ReaderAt, Len or WriterTo.
type signedPutFragmentReader struct {
	data    []byte
	maxRead int
}

func (r *signedPutFragmentReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	if len(p) > r.maxRead {
		p = p[:r.maxRead]
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func verifySignedSDKPut(r *http.Request, accessKey, secret string, want []byte) error {
	if mode := r.Header.Get("X-Amz-Content-Sha256"); mode != "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" {
		return fmt.Errorf("payload mode = %q, want signed streaming payload", mode)
	}
	if length := r.Header.Get("X-Amz-Decoded-Content-Length"); length != strconv.Itoa(len(want)) {
		return fmt.Errorf("decoded Content-Length = %q, want %d", length, len(want))
	}
	if err := s3auth.Verify(r, accessKey, secret); err != nil {
		return fmt.Errorf("verify SDK request signature: %w", err)
	}
	wire, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read signed wire body: %w", err)
	}
	if int64(len(wire)) != r.ContentLength {
		return fmt.Errorf("wire size = %d, Content-Length = %d", len(wire), r.ContentLength)
	}
	// Inspect actual chunk sizes/signatures, not just the decoded body. The
	// terminal signature is mandatory even at exactly one full 64 KiB chunk.
	remaining := wire
	for offset := 0; ; {
		lineEnd := bytes.Index(remaining, []byte("\r\n"))
		if lineEnd < 0 {
			return errors.New("missing signed chunk header")
		}
		parts := strings.Split(string(remaining[:lineEnd]), ";chunk-signature=")
		if len(parts) != 2 || len(parts[1]) != 64 {
			return errors.New("missing 64-character chunk signature")
		}
		if _, err := hex.DecodeString(parts[1]); err != nil {
			return fmt.Errorf("non-hex chunk signature: %w", err)
		}
		size, err := strconv.ParseInt(parts[0], 16, 64)
		wantSize := min(65536, len(want)-offset)
		if err != nil || size != int64(wantSize) {
			return fmt.Errorf("chunk at %d = %d (%v), want %d", offset, size, err, wantSize)
		}
		remaining = remaining[lineEnd+2:]
		if len(remaining) < wantSize+2 || !bytes.Equal(remaining[wantSize:wantSize+2], []byte("\r\n")) {
			return errors.New("truncated chunk or missing terminator")
		}
		remaining = remaining[wantSize+2:]
		offset += wantSize
		if size == 0 {
			if len(remaining) != 0 {
				return errors.New("unexpected bytes after terminal chunk")
			}
			break
		}
	}
	decode := func(body []byte) ([]byte, error) {
		copyRequest := r.Clone(r.Context())
		copyRequest.Body = io.NopCloser(bytes.NewReader(body))
		return s3auth.DecodeAWSChunked(copyRequest, secret)
	}
	decoded, err := decode(wire)
	if err != nil {
		return fmt.Errorf("verify SDK signed chunks: %w", err)
	}
	if sha256.Sum256(decoded) != sha256.Sum256(want) || !bytes.Equal(decoded, want) {
		return fmt.Errorf("decoded checksum/data mismatch: got %d, want %d bytes", len(decoded), len(want))
	}
	// Negative controls prove that the independent verifier authenticates both
	// data and terminal chunks rather than merely removing AWS framing.
	for _, index := range []int{
		bytes.Index(wire, []byte("\r\n")) + 2,
		bytes.LastIndex(wire, []byte("0;chunk-signature=")) + len("0;chunk-signature="),
	} {
		tampered := bytes.Clone(wire)
		if tampered[index] == '0' {
			tampered[index] = '1'
		} else {
			tampered[index] = '0'
		}
		if _, err := decode(tampered); !errors.Is(err, s3auth.ErrInvalidSignature) {
			return fmt.Errorf("tampered chunk at %d: got %v, want invalid signature", index, err)
		}
	}
	return nil
}
