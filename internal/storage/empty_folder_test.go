package storage

import "testing"

func TestNormalizeS3DirectoryPlaceholder(t *testing.T) {
	tests := []struct {
		name          string
		contentLength int64
		want          string
	}{
		{name: "folder/", contentLength: 0, want: "folder/.emptyFolderPlaceholder"},
		{name: "nested/folder/", contentLength: 1, want: "nested/folder/"},
		{name: "streamed/", contentLength: -1, want: "streamed/"},
		{name: "ordinary.txt", contentLength: 0, want: "ordinary.txt"},
		{name: "direct/.emptyFolderPlaceholder", contentLength: 0, want: "direct/.emptyFolderPlaceholder"},
	}
	for _, test := range tests {
		if got := NormalizeS3DirectoryPlaceholder(test.name, test.contentLength); got != test.want {
			t.Errorf("NormalizeS3DirectoryPlaceholder(%q, %d) = %q, want %q", test.name, test.contentLength, got, test.want)
		}
	}
}

func TestIsEmptyFolderPlaceholder(t *testing.T) {
	for _, test := range []struct {
		name string
		want bool
	}{
		{name: ".emptyFolderPlaceholder", want: true},
		{name: "folder/.emptyFolderPlaceholder", want: true},
		{name: "folder/.emptyFolderPlaceholder.txt", want: false},
		{name: "folder/", want: false},
	} {
		if got := IsEmptyFolderPlaceholder(test.name); got != test.want {
			t.Errorf("IsEmptyFolderPlaceholder(%q) = %v, want %v", test.name, got, test.want)
		}
	}
}
