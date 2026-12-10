package storage

import (
	"io"
	"strings"
	"testing"
)

func TestSizedBodyReportsTheDeclaredLength(t *testing.T) {
	body := SizedBody(strings.NewReader("abc"), 3)
	known, ok := body.(interface{ KnownSize() int64 })
	if !ok || known.KnownSize() != 3 {
		t.Fatalf("expected a known size of 3, got %v %v", ok, known)
	}
	if data, _ := io.ReadAll(body); string(data) != "abc" {
		t.Fatalf("body altered: %q", data)
	}
	// An unknown length (chunked transfer) leaves the reader as it was.
	plain := strings.NewReader("abc")
	if SizedBody(plain, -1) != io.Reader(plain) {
		t.Fatal("unknown length must not wrap the reader")
	}
}
