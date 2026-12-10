package server

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

// formatTUSUploadMetadata makes HEAD resumable: clients can reconstruct the
// metadata accepted at creation instead of receiving only offset/length.
func formatTUSUploadMetadata(upload storage.ResumableUpload) string {
	values := [][2]string{
		{"bucketName", upload.Bucket},
		{"objectName", upload.Name},
		{"contentType", upload.ContentType},
		{"cacheControl", upload.CacheControl},
	}
	if upload.UserMetadata != nil {
		if raw, err := json.Marshal(upload.UserMetadata); err == nil {
			values = append(values, [2]string{"metadata", string(raw)})
		}
	}
	encoded := make([]string, 0, len(values))
	for _, value := range values {
		encoded = append(encoded, value[0]+" "+base64.StdEncoding.EncodeToString([]byte(value[1])))
	}
	return strings.Join(encoded, ",")
}
