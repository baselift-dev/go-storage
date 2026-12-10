package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/iceberg"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

type icebergErrorEnvelope struct {
	Error struct {
		Code    int    `json:"code"`
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func TestIcebergRequiresServiceRole(t *testing.T) {
	const secret = "iceberg-test-secret"
	server := icebergHTTPTestServer(secret)
	anonToken, err := auth.MintRoleToken(secret, "anon")
	if err != nil {
		t.Fatal(err)
	}
	authenticatedToken, err := auth.MintRoleToken(secret, "authenticated")
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name          string
		target        string
		authorization string
		message       string
	}{
		{name: "missing token", target: "/iceberg/bucket", message: "Access denied: JWT is not authenticated"},
		{name: "invalid token", target: "/iceberg/v1/config?warehouse=catalog", authorization: "Bearer invalid", message: "Access denied: JWT is not authenticated"},
		{name: "anon role", target: "/iceberg/v1/catalog/namespaces", authorization: "Bearer " + anonToken, message: "Access denied: Invalid role"},
		{name: "authenticated role", target: "/iceberg/v1/catalog/namespaces/ns/tables/table", authorization: "Bearer " + authenticatedToken, message: "Access denied: Invalid role"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := serveIcebergTestRequest(t, server, http.MethodGet, tt.target, "", tt.authorization)
			if response.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d; body=%s", response.Code, http.StatusForbidden, response.Body.String())
			}
			envelope := decodeIcebergErrorEnvelope(t, response)
			if envelope.Error.Code != http.StatusForbidden || envelope.Error.Type != "AccessDenied" || envelope.Error.Message != tt.message {
				t.Fatalf("error = %#v", envelope.Error)
			}
		})
	}

	serviceToken, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	response := serveIcebergTestRequest(t, server, http.MethodGet, "/iceberg/not-a-route", "", "Bearer "+serviceToken)
	if response.Code != http.StatusNotFound {
		t.Fatalf("service-role status = %d, want %d; body=%s", response.Code, http.StatusNotFound, response.Body.String())
	}
}

func TestDecodeIcebergUsesNumberAndRejectsTrailingJSON(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/iceberg/v1/catalog/namespaces/ns/tables/table", strings.NewReader(`{
		"requirements":[{"type":"assert-ref-snapshot-id","snapshot-id":9223372036854775807}],
		"updates":[]
	}`))
	body, err := decodeIceberg(httptest.NewRecorder(), request)
	if err != nil {
		t.Fatalf("decodeIceberg rejected valid JSON: %v", err)
	}
	requirement, ok := body.Requirements[0].(map[string]any)
	if !ok {
		t.Fatalf("requirement type = %T", body.Requirements[0])
	}
	number, ok := requirement["snapshot-id"].(json.Number)
	if !ok || number.String() != "9223372036854775807" {
		t.Fatalf("snapshot-id = %#v (%T), want exact json.Number", requirement["snapshot-id"], requirement["snapshot-id"])
	}

	request = httptest.NewRequest(http.MethodPost, "/iceberg/bucket", strings.NewReader(`{"name":"catalog"} {}`))
	if _, err := decodeIceberg(httptest.NewRecorder(), request); err == nil {
		t.Fatal("decodeIceberg accepted a trailing JSON value")
	}
}

func TestDecodeIcebergAcceptsMetadataLargerThanLegacyFourMiBLimit(t *testing.T) {
	const metadataSize = (4 << 20) + 1024
	payload := `{"name":"table","properties":{"large":"` + strings.Repeat("x", metadataSize) + `"}}`
	request := httptest.NewRequest(http.MethodPost, "/iceberg/v1/catalog/namespaces/ns/tables", strings.NewReader(payload))
	body, err := decodeIceberg(httptest.NewRecorder(), request)
	if err != nil {
		t.Fatalf("decodeIceberg rejected metadata larger than the legacy 4 MiB limit: %v", err)
	}
	if got, _ := body.Properties["large"].(string); len(got) != metadataSize {
		t.Fatalf("decoded metadata length = %d, want %d", len(got), metadataSize)
	}
}

func TestIcebergMetadataBodyLimitReturns413(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/iceberg/bucket", strings.NewReader(`{"name":"catalog"}`))
	request.ContentLength = maxIcebergMetadataBody + 1
	if _, err := decodeIceberg(httptest.NewRecorder(), request); !isRequestBodyTooLarge(err) {
		t.Fatalf("decodeIceberg() error = %v, want MaxBytesError", err)
	}
	streamed := httptest.NewRequest(http.MethodPost, "/iceberg/bucket", strings.NewReader(`{"name":"`+strings.Repeat("x", 64)+`"}`))
	streamed.ContentLength = -1
	if _, err := decodeIcebergWithLimit(httptest.NewRecorder(), streamed, 32); !isRequestBodyTooLarge(err) {
		t.Fatalf("streamed decodeIcebergWithLimit() error = %v, want MaxBytesError", err)
	}

	server := &Server{iceberg: &iceberg.Service{}}
	response := httptest.NewRecorder()
	server.icebergBucket(response, request)
	if response.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body=%s", response.Code, response.Body.String())
	}
	envelope := decodeIcebergErrorEnvelope(t, response)
	if envelope.Error.Code != http.StatusRequestEntityTooLarge || envelope.Error.Type != "EntityTooLarge" {
		t.Fatalf("error = %#v", envelope.Error)
	}
}

func TestValidIcebergCreateTableMatchesNativeRequiredShape(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/iceberg/v1/catalog/namespaces/ns/tables", strings.NewReader(`{
		"name":"table",
		"location":"s3://warehouse/ns/table",
		"properties":{"owner":"storage"},
		"schema":{
			"type":"struct",
			"schema-id":0,
			"identifier-field-ids":[1],
			"fields":[
				{"id":1,"name":"id","required":true,"type":"long","doc":"primary key"},
				{"id":2,"name":"items","required":false,"type":{"type":"list","element-id":3,"element":"string","element-required":false}}
			]
		},
		"spec":{"spec-id":0,"fields":[{"field-id":1000,"source-id":1,"transform":"identity","name":"id"}]},
		"write-order":{"order-id":0,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}
	}`))
	body, err := decodeIceberg(httptest.NewRecorder(), request)
	if err != nil {
		t.Fatalf("decodeIceberg rejected valid create-table JSON: %v", err)
	}
	if !validIcebergCreateTable(body) {
		t.Fatal("validIcebergCreateTable rejected the native required shape")
	}
	if !icebergJSONInteger(json.Number("1.0")) {
		t.Fatal("JSON Schema integer-compatible 1.0 was rejected")
	}
	if !icebergJSONInteger(json.Number("9223372036854775807")) {
		t.Fatal("an exact 64-bit JSON integer was rejected")
	}
}

func TestIcebergRejectsMissingRequiredFieldsAndInvalidMethods(t *testing.T) {
	const secret = "iceberg-test-secret"
	server := icebergHTTPTestServer(secret)
	token, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	authorization := "Bearer " + token

	tests := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantType   string
	}{
		{name: "catalog name", method: http.MethodPost, target: "/iceberg/bucket", body: `{}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "config warehouse", method: http.MethodGet, target: "/iceberg/v1/config", wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "namespace name", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces", body: `{}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "table schema", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table"}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "table location", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","location":"not a uri","schema":{"type":"struct","fields":[]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "table relative location", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","location":"/relative/path","schema":{"type":"struct","fields":[]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field id", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"name":"id","required":true,"type":"long"}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field id type", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":"1","name":"id","required":true,"type":"long"}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field id integer", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":1.5,"name":"id","required":true,"type":"long"}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field name", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":1,"required":true,"type":"long"}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field required", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":1,"name":"id","type":"long"}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "schema field type", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":1,"name":"id","required":true,"type":7}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "identifier field id type", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[],"identifier-field-ids":["1"]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "nested list type", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables", body: `{"name":"table","schema":{"type":"struct","fields":[{"id":1,"name":"items","required":true,"type":{"type":"list","element":"long","element-required":true}}]}}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "commit arrays", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables/table", body: `{}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "commit requirement type", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables/table", body: `{"requirements":[{}],"updates":[]}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "commit update action", method: http.MethodPost, target: "/iceberg/v1/catalog/namespaces/ns/tables/table", body: `{"requirements":[],"updates":[{}]}`, wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "purge value", method: http.MethodDelete, target: "/iceberg/v1/catalog/namespaces/ns/tables/table?purgeRequested=yes", wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "page size", method: http.MethodGet, target: "/iceberg/v1/catalog/namespaces/ns/tables?pageSize=invalid", wantStatus: http.StatusBadRequest, wantType: "InvalidRequest"},
		{name: "bucket method", method: http.MethodPatch, target: "/iceberg/bucket", wantStatus: http.StatusMethodNotAllowed, wantType: "MethodNotAllowed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := serveIcebergTestRequest(t, server, tt.method, tt.target, tt.body, authorization)
			if response.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", response.Code, tt.wantStatus, response.Body.String())
			}
			envelope := decodeIcebergErrorEnvelope(t, response)
			if envelope.Error.Code != tt.wantStatus || envelope.Error.Type != tt.wantType {
				t.Fatalf("error = %#v", envelope.Error)
			}
		})
	}
}

func TestParseIcebergPurgeRequested(t *testing.T) {
	tests := []struct {
		name      string
		query     string
		want      bool
		wantError bool
	}{
		{name: "default false", want: false},
		{name: "lower false", query: "?purgeRequested=false", want: false},
		{name: "title false", query: "?purgeRequested=False", want: false},
		{name: "lower true", query: "?purgeRequested=true", want: true},
		{name: "title true", query: "?purgeRequested=True", want: true},
		{name: "empty", query: "?purgeRequested=", wantError: true},
		{name: "invalid capitalization", query: "?purgeRequested=TRUE", wantError: true},
		{name: "duplicate", query: "?purgeRequested=true&purgeRequested=false", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodDelete, "/iceberg/table"+tt.query, nil)
			got, err := parseIcebergPurgeRequested(request)
			if (err != nil) != tt.wantError {
				t.Fatalf("error = %v, wantError=%v", err, tt.wantError)
			}
			if got != tt.want {
				t.Fatalf("purge = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestParseIcebergBucketPagination(t *testing.T) {
	tests := []struct {
		name       string
		query      string
		wantOffset int
		wantLimit  int
		wantError  bool
	}{
		{name: "omitted"},
		{name: "explicit", query: "?offset=2&limit=7", wantOffset: 2, wantLimit: 7},
		{name: "zero offset", query: "?offset=0&limit=1", wantLimit: 1},
		{name: "negative offset", query: "?offset=-1", wantError: true},
		{name: "zero limit", query: "?limit=0", wantError: true},
		{name: "invalid limit", query: "?limit=lots", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/iceberg/bucket"+tt.query, nil)
			offset, limit, err := parseIcebergBucketPagination(request)
			if errors.Is(err, iceberg.ErrInvalid) != tt.wantError {
				t.Fatalf("error = %v, wantError=%v", err, tt.wantError)
			}
			if offset != tt.wantOffset || limit != tt.wantLimit {
				t.Fatalf("pagination = (%d,%d), want (%d,%d)", offset, limit, tt.wantOffset, tt.wantLimit)
			}
		})
	}
}

func TestIcebergPageTokenIsBoundToResource(t *testing.T) {
	token := encodeIcebergPageToken("table", "catalog-a", "namespace-a", "table-009")
	request := httptest.NewRequest(http.MethodGet, "/iceberg/tables?pageSize=25&pageToken="+token, nil)
	pageSize, cursor, err := parseIcebergPage(request, "table", "catalog-a", "namespace-a", 100)
	if err != nil {
		t.Fatal(err)
	}
	if pageSize != 25 || cursor != "table-009" {
		t.Fatalf("page = (%d,%q), want (25,%q)", pageSize, cursor, "table-009")
	}

	for _, mismatch := range []struct {
		kind, catalog, namespace string
	}{
		{kind: "namespace", catalog: "catalog-a", namespace: "namespace-a"},
		{kind: "table", catalog: "catalog-b", namespace: "namespace-a"},
		{kind: "table", catalog: "catalog-a", namespace: "namespace-b"},
	} {
		if _, _, err := parseIcebergPage(request, mismatch.kind, mismatch.catalog, mismatch.namespace, 100); !errors.Is(err, iceberg.ErrInvalid) {
			t.Fatalf("mismatched token accepted for %#v: %v", mismatch, err)
		}
	}

	for _, query := range []string{"?pageSize=0", "?pageSize=1001", "?pageSize=bad", "?pageToken=not-base64"} {
		request := httptest.NewRequest(http.MethodGet, "/iceberg/tables"+query, nil)
		if _, _, err := parseIcebergPage(request, "table", "catalog-a", "namespace-a", 100); !errors.Is(err, iceberg.ErrInvalid) {
			t.Fatalf("invalid query %q accepted: %v", query, err)
		}
	}
}

func TestNormalizeRemoteIcebergErrorMatchesNativeFallbacks(t *testing.T) {
	tests := []struct {
		status      int
		wantStatus  int
		wantType    string
		wantMessage string
	}{
		{http.StatusBadRequest, http.StatusBadRequest, "BadRequestException", "Bad request"},
		{http.StatusUnauthorized, http.StatusUnauthorized, "NotAuthorizedException", "Unauthorized"},
		{http.StatusForbidden, http.StatusForbidden, "NotAuthorizedException", "Forbidden"},
		{http.StatusNotFound, http.StatusNotFound, "NoSuchNamespaceException", "Not found"},
		{http.StatusNotAcceptable, http.StatusNotAcceptable, "UnsupportedOperationException", "Unsupported operation"},
		{http.StatusConflict, http.StatusConflict, "AlreadyExistsException", "Resource already exists"},
		{419, 419, "AuthenticationTimeoutException", "Authentication timeout"},
		{http.StatusUnprocessableEntity, http.StatusUnprocessableEntity, "UnprocessableEntityException", "Unprocessable entity"},
		{http.StatusServiceUnavailable, http.StatusServiceUnavailable, "SlowDownException", "Service unavailable"},
		{http.StatusInternalServerError, http.StatusInternalServerError, "InternalServerError", "Internal server error"},
		{http.StatusTooManyRequests, http.StatusInternalServerError, "InternalServerError", "Internal server error"},
	}
	for _, tt := range tests {
		status, kind, message := normalizeRemoteIcebergError(tt.status, "", "")
		if status != tt.wantStatus || kind != tt.wantType || message != tt.wantMessage {
			t.Fatalf("status %d normalized to (%d,%q,%q), want (%d,%q,%q)", tt.status, status, kind, message, tt.wantStatus, tt.wantType, tt.wantMessage)
		}
	}

	status, kind, message := normalizeRemoteIcebergError(http.StatusTeapot, "RemoteType", "remote message")
	if status != http.StatusTeapot || kind != "RemoteType" || message != "remote message" {
		t.Fatalf("valid remote envelope was not preserved: (%d,%q,%q)", status, kind, message)
	}
}

func TestIcebergCatalogConflictUsesNativeEnvelope(t *testing.T) {
	server := &Server{}
	response := httptest.NewRecorder()
	server.icebergErr(response, iceberg.ErrCatalogExists)
	if response.Code != http.StatusConflict {
		t.Fatalf("status = %d, body=%s", response.Code, response.Body.String())
	}
	envelope := decodeIcebergErrorEnvelope(t, response)
	if envelope.Error.Type != "ResourceAlreadyExists" || envelope.Error.Message != "The resource already exists" {
		t.Fatalf("error = %#v", envelope.Error)
	}
}

func TestIcebergRemoteGatewayFailureUsesInternalServerEnvelope(t *testing.T) {
	server := &Server{}
	response := httptest.NewRecorder()
	server.icebergErr(response, fmt.Errorf("catalog read: %w", iceberg.ErrRemoteCatalog))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, body=%s", response.Code, response.Body.String())
	}
	envelope := decodeIcebergErrorEnvelope(t, response)
	if envelope.Error.Type != "InternalServerError" || envelope.Error.Message != "Internal server error" {
		t.Fatalf("error = %#v", envelope.Error)
	}
}

func icebergHTTPTestServer(secret string) *Server {
	server := New(config.Config{JWTSecret: secret})
	server.service = &storage.Service{}
	server.iceberg = &iceberg.Service{}
	return server
}

func serveIcebergTestRequest(t *testing.T, server *Server, method, target, body, authorization string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	return response
}

func decodeIcebergErrorEnvelope(t *testing.T, response *httptest.ResponseRecorder) icebergErrorEnvelope {
	t.Helper()
	var envelope icebergErrorEnvelope
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error body %q: %v", response.Body.String(), err)
	}
	return envelope
}
