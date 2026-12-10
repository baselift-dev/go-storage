package server

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/database"
)

func withDatabaseRequestScope(r *http.Request, tusURLPath string) *http.Request {
	if r == nil {
		return r
	}
	headers := make(map[string]any, len(r.Header))
	for name, values := range r.Header {
		name = strings.ToLower(name)
		if len(values) == 1 {
			headers[name] = values[0]
		} else {
			headers[name] = append([]string(nil), values...)
		}
	}
	if r.Host != "" {
		headers["host"] = r.Host
	}
	if r.ContentLength >= 0 {
		headers["content-length"] = strconv.FormatInt(r.ContentLength, 10)
	}
	if len(r.TransferEncoding) != 0 {
		headers["transfer-encoding"] = strings.Join(r.TransferEncoding, ", ")
	}
	path := r.URL.RequestURI()
	if path == "" {
		path = r.URL.Path
	}
	scope := database.RequestScope{
		JWT:       bearerRequestToken(r.Header.Get("Authorization")),
		Headers:   headers,
		Method:    r.Method,
		Path:      path,
		Operation: requestOperation(r, tusURLPath),
	}
	return r.WithContext(database.WithRequestScope(r.Context(), scope))
}

func bearerRequestToken(authorization string) string {
	authorization = strings.TrimSpace(authorization)
	if len(authorization) < len("bearer ") || !strings.EqualFold(authorization[:len("bearer ")], "bearer ") {
		return ""
	}
	return strings.TrimSpace(authorization[len("bearer "):])
}

func requestOperation(r *http.Request, tusURLPath string) string {
	if r == nil || r.URL == nil {
		return ""
	}
	if route, ok := MatchTUSRoute(tusURLPath, r.URL.Path); ok {
		operation := ""
		switch r.Method {
		case http.MethodOptions:
			operation = "storage.tus.options"
		case http.MethodPost:
			// Native Storage registers POST on both the collection and wildcard
			// TUS routes, so POST /:uploadId retains the create operation name.
			operation = "storage.tus.upload.create"
		case http.MethodPut, http.MethodPatch:
			if route.UploadID != "" {
				operation = "storage.tus.upload.part"
			}
		case http.MethodHead:
			if route.UploadID != "" {
				operation = "storage.tus.upload.get"
			}
		case http.MethodDelete:
			if route.UploadID != "" {
				operation = "storage.tus.upload.delete"
			}
		}
		if route.Signed && operation != "" {
			operation += "_signed"
		}
		return operation
	}
	if operation := icebergRequestOperation(r); operation != "" {
		return operation
	}
	if operation := vectorRequestOperation(r.URL.Path); operation != "" {
		return operation
	}
	if strings.HasPrefix(r.URL.Path, "/bucket") {
		return bucketRequestOperation(r)
	}
	if strings.HasPrefix(r.URL.Path, "/object/") {
		return objectRequestOperation(r)
	}
	if strings.HasPrefix(r.URL.Path, "/s3") {
		return s3RequestOperation(r)
	}
	if strings.HasPrefix(r.URL.Path, "/cdn/") && r.Method == http.MethodDelete {
		return "storage.cdn.purge_object_cache"
	}
	if strings.HasPrefix(r.URL.Path, "/render/image/") && r.Method == http.MethodGet {
		switch strings.SplitN(strings.TrimPrefix(r.URL.Path, "/render/image/"), "/", 2)[0] {
		case "public":
			return "storage.render.image_public"
		case "authenticated":
			return "storage.render.image_authenticated"
		case "sign":
			return "storage.render.image_sign"
		}
	}
	return ""
}

func icebergRequestOperation(r *http.Request) string {
	path := strings.TrimPrefix(r.URL.Path, "/iceberg/")
	if path == "v1/config" && r.Method == http.MethodGet {
		return "storage.iceberg.config.get"
	}
	parts := strings.Split(path, "/")
	if len(parts) < 3 || parts[0] != "v1" || parts[1] == "" || parts[2] != "namespaces" {
		return ""
	}
	if len(parts) == 3 {
		switch r.Method {
		case http.MethodPost:
			return "storage.iceberg.namespace.create"
		case http.MethodGet:
			return "storage.iceberg.namespace.list"
		}
		return ""
	}
	if len(parts) == 4 {
		switch r.Method {
		case http.MethodHead:
			return "storage.iceberg.namespace.exists"
		case http.MethodGet:
			return "storage.iceberg.namespace.load"
		case http.MethodDelete:
			return "storage.iceberg.namespace.drop"
		}
		return ""
	}
	if parts[4] != "tables" {
		return ""
	}
	if len(parts) == 5 {
		switch r.Method {
		case http.MethodPost:
			return "storage.iceberg.table.create"
		case http.MethodGet:
			return "storage.iceberg.table.list"
		}
		return ""
	}
	if len(parts) == 6 {
		switch r.Method {
		case http.MethodHead:
			return "storage.iceberg.table.exists"
		case http.MethodGet:
			return "storage.iceberg.table.load"
		case http.MethodPost:
			return "storage.iceberg.table.commit"
		case http.MethodDelete:
			return "storage.iceberg.table.drop"
		}
	}
	return ""
}

func bucketRequestOperation(r *http.Request) string {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/bucket"), "/")
	if rest == "" {
		switch r.Method {
		case http.MethodPost:
			return "storage.bucket.create"
		case http.MethodGet:
			return "storage.bucket.list"
		}
		return ""
	}
	parts := strings.Split(rest, "/")
	if len(parts) == 2 && parts[1] == "empty" && r.Method == http.MethodPost {
		return "storage.bucket.empty"
	}
	if len(parts) != 1 {
		return ""
	}
	switch r.Method {
	case http.MethodGet:
		return "storage.bucket.get"
	case http.MethodPut:
		return "storage.bucket.update"
	case http.MethodDelete:
		return "storage.bucket.delete"
	}
	return ""
}

func objectRequestOperation(r *http.Request) string {
	path := r.URL.Path
	switch path {
	case "/object/copy":
		return "storage.object.copy"
	case "/object/move":
		return "storage.object.move"
	}
	if strings.HasPrefix(path, "/object/list-v2/") && r.Method == http.MethodPost {
		return "storage.object.list_v2"
	}
	if strings.HasPrefix(path, "/object/list/") && r.Method == http.MethodPost {
		return "storage.object.list"
	}
	if strings.HasPrefix(path, "/object/upload/sign/") {
		switch r.Method {
		case http.MethodPost:
			return "storage.object.sign_upload_url"
		case http.MethodPut:
			return "storage.object.upload_signed"
		}
		return ""
	}
	if strings.HasPrefix(path, "/object/sign/") {
		rest := strings.Trim(strings.TrimPrefix(path, "/object/sign/"), "/")
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			return "storage.object.get_signed"
		}
		if r.Method == http.MethodPost {
			if strings.Contains(rest, "/") {
				return "storage.object.sign"
			}
			return "storage.object.sign_many"
		}
	}
	if strings.HasPrefix(path, "/object/info/") {
		rest := strings.TrimPrefix(path, "/object/info/")
		if strings.HasPrefix(rest, "public/") {
			return "storage.object.info_public"
		}
		return "object.get_authenticated_info"
	}
	rest := strings.TrimPrefix(path, "/object/")
	if strings.HasPrefix(rest, "public/") && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
		if r.Method == http.MethodHead {
			return "storage.object.info_public"
		}
		return "storage.object.get_public"
	}
	if r.Method == http.MethodDelete {
		if strings.Count(strings.Trim(rest, "/"), "/") == 0 {
			return "storage.object.delete_many"
		}
		return "storage.object.delete"
	}
	switch r.Method {
	case http.MethodPost:
		return "storage.object.upload"
	case http.MethodPut:
		return "storage.object.upload_update"
	case http.MethodHead:
		return "object.head_authenticated_info"
	case http.MethodGet:
		return "storage.object.get_authenticated"
	}
	return ""
}

func s3RequestOperation(r *http.Request) string {
	rest := strings.Trim(strings.TrimPrefix(r.URL.Path, "/s3"), "/")
	if rest == "" {
		if r.Method == http.MethodGet {
			return "storage.s3.bucket.list"
		}
		return ""
	}
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) == 1 || parts[1] == "" {
		switch r.Method {
		case http.MethodPost:
			if r.URL.Query().Has("delete") {
				return "storage.s3.object.delete_many"
			}
			// Browser-style S3 presigned POST uploads target /s3/:bucket
			// without an object key in the URL; the form policy carries the key.
			return "storage.s3.upload"
		case http.MethodPut:
			return "storage.s3.bucket.create"
		case http.MethodHead:
			return "storage.s3.bucket.head"
		case http.MethodDelete:
			return "storage.s3.bucket.delete"
		case http.MethodGet:
			switch {
			case r.URL.Query().Has("versioning"):
				return "storage.s3.bucket.get_versioning"
			case r.URL.Query().Has("location"):
				return "storage.s3.bucket.get_location"
			case r.URL.Query().Has("uploads"):
				return "storage.s3.upload.list_multipart"
			default:
				return "storage.s3.object.list"
			}
		}
		return ""
	}
	if r.URL.Query().Has("tagging") && r.Method == http.MethodGet {
		return "storage.s3.object.get_tagging"
	}
	if r.URL.Query().Has("uploads") && r.Method == http.MethodPost {
		return "storage.s3.upload.create_multipart"
	}
	if r.URL.Query().Get("uploadId") != "" {
		switch r.Method {
		case http.MethodPut:
			if r.Header.Get("x-amz-copy-source") != "" {
				return "storage.s3.upload.part_copy"
			}
			return "storage.s3.upload.part"
		case http.MethodGet:
			return "storage.s3.upload.list_parts"
		case http.MethodPost:
			return "storage.s3.upload.complete_multipart"
		case http.MethodDelete:
			return "storage.s3.upload.abort_multipart"
		}
	}
	switch r.Method {
	case http.MethodPut:
		if r.Header.Get("x-amz-copy-source") != "" {
			return "storage.s3.object.copy"
		}
		return "storage.s3.upload"
	case http.MethodPost:
		return "storage.s3.upload"
	case http.MethodGet:
		return "storage.s3.object.get"
	case http.MethodHead:
		return "storage.s3.object.info"
	case http.MethodDelete:
		return "storage.s3.object.delete"
	}
	return ""
}

func vectorRequestOperation(path string) string {
	return map[string]string{
		"/vector/CreateVectorBucket": "storage.vector.bucket.create",
		"/vector/DeleteVectorBucket": "storage.vector.bucket.delete",
		"/vector/ListVectorBuckets":  "storage.vector.bucket.list",
		"/vector/GetVectorBucket":    "storage.vector.bucket.get",
		"/vector/CreateIndex":        "storage.vector.index.create",
		"/vector/DeleteIndex":        "storage.vector.index.delete",
		"/vector/ListIndexes":        "storage.vector.index.list",
		"/vector/GetIndex":           "storage.vector.index.get",
		"/vector/GetVectors":         "storage.vector.vectors.get",
		"/vector/PutVectors":         "storage.vector.vectors.put",
		"/vector/ListVectors":        "storage.vector.vectors.list",
		"/vector/QueryVectors":       "storage.vector.vectors.query",
		"/vector/DeleteVectors":      "storage.vector.vectors.delete",
	}[path]
}
