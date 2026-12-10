package server

import (
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestObjectRobotsTag(t *testing.T) {
	tests := []struct {
		value string
		want  string
	}{
		{"", "none"},
		{"noindex, nofollow", "noindex, nofollow"},
		{"max-image-preview: large", "max-image-preview: large"},
		{"googlebot: noindex", "googlebot: noindex"},
		{"max-video-preview: -1", "max-video-preview: -1"},
		{"garbage", "none"},
		{"none\r\nX-Evil: true", "none"},
	}
	for _, test := range tests {
		object := storage.Object{Metadata: map[string]any{"xRobotsTag": test.value}}
		if got := objectRobotsTag(object); got != test.want {
			t.Errorf("objectRobotsTag(%q) = %q, want %q", test.value, got, test.want)
		}
	}
}
