package server

import (
	"net/http"
	"strconv"
)

const (
	tusAllowedHeaders = "Authorization, Content-Type, Location, Tus-Extension, Tus-Max-Size, Tus-Resumable, Tus-Version, Upload-Concat, Upload-Defer-Length, Upload-Length, Upload-Metadata, Upload-Offset, X-HTTP-Method-Override, X-Requested-With, X-Forwarded-Host, X-Forwarded-Proto, Forwarded, Authorization, X-Upsert, Upload-Expires, ApiKey, x-signature"
	tusExposedHeaders = "Authorization, Content-Type, Location, Tus-Extension, Tus-Max-Size, Tus-Resumable, Tus-Version, Upload-Concat, Upload-Defer-Length, Upload-Length, Upload-Metadata, Upload-Offset, X-HTTP-Method-Override, X-Requested-With, X-Forwarded-Host, X-Forwarded-Proto, Forwarded,"
)

// writeTUSOptionsHeaders reproduces the native Storage TUS negotiation and
// preflight headers. creation-defer-length is intentionally not advertised:
// this server currently requires Upload-Length and must not promise an
// extension it cannot execute.
func writeTUSOptionsHeaders(header http.Header, maxSize int64) {
	header.Set("Access-Control-Allow-Headers", tusAllowedHeaders)
	header.Set("Access-Control-Allow-Methods", "POST, HEAD, PATCH, OPTIONS, DELETE")
	header.Set("Access-Control-Allow-Origin", "*")
	header.Set("Access-Control-Expose-Headers", tusExposedHeaders)
	header.Set("Access-Control-Max-Age", "86400")
	header.Set("Tus-Resumable", "1.0.0")
	header.Set("Tus-Version", "1.0.0")
	header.Set("Tus-Extension", "creation,creation-with-upload,termination,expiration")
	if maxSize > 0 {
		header.Set("Tus-Max-Size", strconv.FormatInt(maxSize, 10))
	} else {
		header.Del("Tus-Max-Size")
	}
}
