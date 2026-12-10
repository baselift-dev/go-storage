package server

import (
	"reflect"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestFormatTUSUploadMetadataRoundTrips(t *testing.T) {
	upload := storage.ResumableUpload{
		Bucket: "bucket", Name: "folder/object.txt", ContentType: "text/plain",
		CacheControl: "max-age=60", UserMetadata: map[string]any{"owner": "alice"},
	}
	encoded := formatTUSUploadMetadata(upload)
	values, err := parseTusMetadata(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if values["bucketName"] != upload.Bucket || values["objectName"] != upload.Name ||
		values["contentType"] != upload.ContentType || values["cacheControl"] != upload.CacheControl ||
		values["metadata"] != `{"owner":"alice"}` {
		t.Fatalf("metadata = %#v", values)
	}
	if got := parseTusUserMetadata(values); !reflect.DeepEqual(got, upload.UserMetadata) {
		t.Fatalf("user metadata = %#v, want %#v", got, upload.UserMetadata)
	}
}
