package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequestOperationMatchesNativeRouteContract(t *testing.T) {
	const tusPath = "/upload/resumable"
	tests := []struct {
		name   string
		method string
		target string
		header map[string]string
		want   string
	}{
		{name: "object list", method: http.MethodPost, target: "/object/list/bucket", want: "storage.object.list"},
		{name: "object get", method: http.MethodGet, target: "/object/authenticated/bucket/key", want: "storage.object.get_authenticated"},
		{name: "public object head", method: http.MethodHead, target: "/object/public/bucket/key", want: "storage.object.info_public"},
		{name: "authenticated object head", method: http.MethodHead, target: "/object/authenticated/bucket/key", want: "object.head_authenticated_info"},
		{name: "canonical object head", method: http.MethodHead, target: "/object/bucket/key", want: "object.head_authenticated_info"},
		{name: "authenticated object info", method: http.MethodGet, target: "/object/info/authenticated/bucket/key", want: "object.get_authenticated_info"},
		{name: "canonical object info", method: http.MethodGet, target: "/object/info/bucket/key", want: "object.get_authenticated_info"},
		{name: "s3 upload", method: http.MethodPut, target: "/s3/bucket/key", want: "storage.s3.upload"},
		{name: "s3 presigned post upload", method: http.MethodPost, target: "/s3/bucket", want: "storage.s3.upload"},
		{name: "s3 multipart part copy", method: http.MethodPut, target: "/s3/bucket/key?uploadId=id&partNumber=1", header: map[string]string{"x-amz-copy-source": "/source/key"}, want: "storage.s3.upload.part_copy"},
		{name: "vector query", method: http.MethodPost, target: "/vector/QueryVectors", want: "storage.vector.vectors.query"},
		{name: "iceberg create table", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", want: "storage.iceberg.table.create"},
		{name: "tus create", method: http.MethodPost, target: tusPath, want: "storage.tus.upload.create"},
		{name: "tus wildcard post", method: http.MethodPost, target: tusPath + "/id", want: "storage.tus.upload.create"},
		{name: "tus wildcard put", method: http.MethodPut, target: tusPath + "/id", want: "storage.tus.upload.part"},
		{name: "tus patch", method: http.MethodPatch, target: tusPath + "/id", want: "storage.tus.upload.part"},
		{name: "tus head", method: http.MethodHead, target: tusPath + "/id", want: "storage.tus.upload.get"},
		{name: "tus delete", method: http.MethodDelete, target: tusPath + "/id", want: "storage.tus.upload.delete"},
		{name: "tus options", method: http.MethodOptions, target: tusPath + "/id", want: "storage.tus.options"},
		{name: "signed tus create", method: http.MethodPost, target: tusPath + "/sign", want: "storage.tus.upload.create_signed"},
		{name: "signed tus wildcard post", method: http.MethodPost, target: tusPath + "/sign/id", want: "storage.tus.upload.create_signed"},
		{name: "signed tus wildcard put", method: http.MethodPut, target: tusPath + "/sign/id", want: "storage.tus.upload.part_signed"},
		{name: "signed tus patch", method: http.MethodPatch, target: tusPath + "/sign/id", want: "storage.tus.upload.part_signed"},
		{name: "signed tus head", method: http.MethodHead, target: tusPath + "/sign/id", want: "storage.tus.upload.get_signed"},
		{name: "signed tus delete", method: http.MethodDelete, target: tusPath + "/sign/id", want: "storage.tus.upload.delete_signed"},
		{name: "signed tus options", method: http.MethodOptions, target: tusPath + "/sign/id", want: "storage.tus.options_signed"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(test.method, test.target, nil)
			for name, value := range test.header {
				request.Header.Set(name, value)
			}
			if got := requestOperation(request, tusPath); got != test.want {
				t.Fatalf("requestOperation(%s %s) = %q, want %q", test.method, test.target, got, test.want)
			}
		})
	}
}
