package server

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/iceberg"
)

type icebergBody struct {
	Name         string         `json:"name"`
	Location     *string        `json:"location"`
	Namespace    string         `json:"namespace"`
	Properties   map[string]any `json:"properties"`
	Schema       map[string]any `json:"schema"`
	Spec         map[string]any `json:"spec"`
	StageCreate  bool           `json:"stage-create"`
	WriteOrder   map[string]any `json:"write-order"`
	Requirements []any          `json:"requirements"`
	Updates      []any          `json:"updates"`
}

const maxIcebergMetadataBody = 64 << 20

func (s *Server) handleIceberg(w http.ResponseWriter, r *http.Request) {
	if !s.authorizeIceberg(w, r) {
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/iceberg/")
	if path == "bucket" {
		s.icebergBucket(w, r)
		return
	}
	if strings.HasPrefix(path, "bucket/") {
		name := strings.TrimPrefix(path, "bucket/")
		if name == "" || strings.Contains(name, "/") {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		if r.Method != http.MethodDelete {
			s.icebergMethodNotAllowed(w, http.MethodDelete)
			return
		}
		err := s.iceberg.DeleteCatalog(r.Context(), name)
		if err == nil {
			s.writeJSON(w, http.StatusOK, map[string]any{"message": "Successfully deleted"})
		} else {
			s.icebergErr(w, err)
		}
		return
	}
	if path == "v1/config" {
		if r.Method != http.MethodGet {
			s.icebergMethodNotAllowed(w, http.MethodGet)
			return
		}
		warehouse := r.URL.Query().Get("warehouse")
		if strings.TrimSpace(warehouse) == "" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		_, err := s.iceberg.GetNamespace(r.Context(), warehouse, "__unused__")
		if err != nil && !errors.Is(err, iceberg.ErrNamespace) {
			s.icebergErr(w, err)
			return
		}
		s.writeJSON(w, 200, map[string]any{
			"defaults": map[string]any{
				"write.object-storage.partitioned-paths": "false",
				"s3.delete-enabled":                      "false",
				"io-impl":                                "org.apache.iceberg.aws.s3.S3FileIO",
				"write.object-storage.enabled":           "true",
				"prefix":                                 warehouse,
				"rest-metrics-reporting-enabled":         "false",
			},
			"overrides": map[string]any{"prefix": warehouse},
		})
		return
	}
	parts := strings.Split(path, "/")
	if len(parts) < 3 || parts[0] != "v1" || strings.TrimSpace(parts[1]) == "" {
		s.writeError(w, 404, "404", "not_found", "Route not found")
		return
	}
	catalog := parts[1]
	if len(parts) == 3 && parts[2] == "namespaces" {
		s.icebergNamespaces(w, r, catalog)
		return
	}
	if len(parts) >= 4 && parts[2] == "namespaces" {
		namespace := parts[3]
		if strings.TrimSpace(namespace) == "" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		if len(parts) == 4 {
			s.icebergNamespace(w, r, catalog, namespace)
			return
		}
		if len(parts) >= 5 && parts[4] == "tables" {
			if len(parts) == 5 {
				s.icebergTables(w, r, catalog, namespace)
				return
			}
			if len(parts) == 6 {
				if strings.TrimSpace(parts[5]) == "" {
					s.icebergErr(w, iceberg.ErrInvalid)
					return
				}
				s.icebergTable(w, r, catalog, namespace, parts[5])
				return
			}
		}
	}
	s.writeError(w, 404, "404", "not_found", "Route not found")
}

func (s *Server) authorizeIceberg(w http.ResponseWriter, r *http.Request) bool {
	claims, err := s.parseBearer(r.Header.Get("Authorization"))
	if err != nil {
		s.writeIcebergError(w, http.StatusForbidden, "AccessDenied", "Access denied: JWT is not authenticated")
		return false
	}
	if !claims.IsServiceRole() {
		s.writeIcebergError(w, http.StatusForbidden, "AccessDenied", "Access denied: Invalid role")
		return false
	}
	return true
}

func decodeIceberg(w http.ResponseWriter, r *http.Request) (icebergBody, error) {
	return decodeIcebergWithLimit(w, r, maxIcebergMetadataBody)
}

func decodeIcebergWithLimit(w http.ResponseWriter, r *http.Request, limit int64) (icebergBody, error) {
	var b icebergBody
	if r.ContentLength > limit {
		return b, &http.MaxBytesError{Limit: limit}
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.UseNumber()
	if err := decoder.Decode(&b); err != nil {
		return b, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		if err == nil {
			return b, errors.New("multiple JSON values")
		}
		return b, err
	}
	return b, nil
}

func (s *Server) writeIcebergDecodeError(w http.ResponseWriter, err error) {
	if isRequestBodyTooLarge(err) {
		s.writeIcebergError(w, http.StatusRequestEntityTooLarge, "EntityTooLarge", "The request body exceeds the maximum allowed size")
		return
	}
	s.icebergErr(w, iceberg.ErrInvalid)
}
func (s *Server) icebergBucket(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		b, err := decodeIceberg(w, r)
		if err != nil {
			s.writeIcebergDecodeError(w, err)
			return
		}
		if strings.TrimSpace(b.Name) == "" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		x, e := s.iceberg.CreateCatalog(r.Context(), b.Name)
		if e == nil {
			s.writeJSON(w, 200, icebergBucketJSON(x))
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodGet:
		x, e := s.iceberg.ListCatalogs(r.Context(), r.URL.Query().Get("search"))
		if e != nil {
			s.icebergErr(w, e)
			return
		}
		sortColumn := r.URL.Query().Get("sortColumn")
		if sortColumn == "" {
			sortColumn = "name"
		}
		if sortColumn != "id" && sortColumn != "name" && sortColumn != "created_at" && sortColumn != "updated_at" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		sortOrder := strings.ToLower(r.URL.Query().Get("sortOrder"))
		if sortOrder == "" {
			sortOrder = "asc"
		}
		if sortOrder != "asc" && sortOrder != "desc" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		sort.SliceStable(x, func(i, j int) bool {
			comparison := 0
			switch sortColumn {
			case "id":
				comparison = strings.Compare(x[i].InternalID, x[j].InternalID)
			case "created_at":
				comparison = x[i].CreatedAt.Compare(x[j].CreatedAt)
			case "updated_at":
				comparison = x[i].UpdatedAt.Compare(x[j].UpdatedAt)
			default:
				comparison = strings.Compare(x[i].Name, x[j].Name)
			}
			if comparison == 0 {
				comparison = strings.Compare(x[i].Name, x[j].Name)
			}
			if sortOrder == "desc" {
				return comparison > 0
			}
			return comparison < 0
		})
		offset, limit, err := parseIcebergBucketPagination(r)
		if err != nil {
			s.icebergErr(w, err)
			return
		}
		if offset > len(x) {
			offset = len(x)
		}
		end := len(x)
		if limit > 0 && offset+limit < end {
			end = offset + limit
		}
		out := make([]map[string]any, 0, end-offset)
		for _, catalog := range x[offset:end] {
			out = append(out, icebergBucketJSON(catalog))
		}
		s.writeJSON(w, 200, out)
	default:
		s.icebergMethodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func icebergBucketJSON(catalog iceberg.Catalog) map[string]any {
	return map[string]any{
		"id": catalog.Name, "name": catalog.Name,
		"created_at": catalog.CreatedAt, "updated_at": catalog.UpdatedAt,
	}
}

func parseIcebergBucketPagination(r *http.Request) (int, int, error) {
	offset, limit := 0, 0
	var err error
	if value := r.URL.Query().Get("offset"); value != "" {
		offset, err = strconv.Atoi(value)
		if err != nil || offset < 0 {
			return 0, 0, iceberg.ErrInvalid
		}
	}
	if value := r.URL.Query().Get("limit"); value != "" {
		limit, err = strconv.Atoi(value)
		if err != nil || limit < 1 {
			return 0, 0, iceberg.ErrInvalid
		}
	}
	return offset, limit, nil
}

type icebergPageToken struct {
	Kind      string `json:"kind"`
	Catalog   string `json:"catalog"`
	Namespace string `json:"namespace,omitempty"`
	Cursor    string `json:"cursor"`
}

func encodeIcebergPageToken(kind, catalog, namespace, cursor string) string {
	raw, _ := json.Marshal(icebergPageToken{Kind: kind, Catalog: catalog, Namespace: namespace, Cursor: cursor})
	return base64.RawURLEncoding.EncodeToString(raw)
}

func parseIcebergPage(r *http.Request, kind, catalog, namespace string, defaultSize int) (int, string, error) {
	pageSize := defaultSize
	if value := r.URL.Query().Get("pageSize"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed < 1 || parsed > 1000 {
			return 0, "", iceberg.ErrInvalid
		}
		pageSize = parsed
	}
	token := r.URL.Query().Get("pageToken")
	if token == "" {
		return pageSize, "", nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return 0, "", iceberg.ErrInvalid
	}
	var value icebergPageToken
	if err := json.Unmarshal(raw, &value); err != nil || value.Kind != kind || value.Catalog != catalog || value.Namespace != namespace || value.Cursor == "" {
		return 0, "", iceberg.ErrInvalid
	}
	return pageSize, value.Cursor, nil
}

func (s *Server) icebergNamespaces(w http.ResponseWriter, r *http.Request, c string) {
	switch r.Method {
	case http.MethodPost:
		b, err := decodeIceberg(w, r)
		if err != nil {
			s.writeIcebergDecodeError(w, err)
			return
		}
		if strings.TrimSpace(b.Namespace) == "" {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		x, e := s.iceberg.CreateNamespace(r.Context(), c, b.Namespace, b.Properties)
		if e == nil {
			s.writeJSON(w, 200, map[string]any{"namespace": []string{x.Name}, "properties": x.Properties})
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodGet:
		x, e := s.iceberg.ListNamespaces(r.Context(), c)
		if e != nil {
			s.icebergErr(w, e)
			return
		}
		pageSize, cursor, err := parseIcebergPage(r, "namespace", c, "", 100)
		if err != nil {
			s.icebergErr(w, err)
			return
		}
		if r.URL.Query().Get("parent") != "" {
			x = nil // The current metastore supports only root-level namespaces.
		}
		start := sort.Search(len(x), func(i int) bool { return x[i].Name > cursor })
		end := min(start+pageSize, len(x))
		out := make([][]string, 0, end-start)
		for _, n := range x[start:end] {
			out = append(out, []string{n.Name})
		}
		response := map[string]any{"namespaces": out}
		if end < len(x) {
			response["next-page-token"] = encodeIcebergPageToken("namespace", c, "", x[end-1].Name)
		}
		s.writeJSON(w, 200, response)
	default:
		s.icebergMethodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}
func (s *Server) icebergNamespace(w http.ResponseWriter, r *http.Request, c, n string) {
	switch r.Method {
	case http.MethodHead:
		_, e := s.iceberg.GetNamespace(r.Context(), c, n)
		if e == nil {
			w.WriteHeader(204)
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodGet:
		x, e := s.iceberg.GetNamespace(r.Context(), c, n)
		if e == nil {
			s.writeJSON(w, 200, map[string]any{"namespace": []string{x.Name}, "properties": x.Properties})
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodDelete:
		e := s.iceberg.DropNamespace(r.Context(), c, n)
		if e == nil {
			w.WriteHeader(204)
		} else {
			s.icebergErr(w, e)
		}
	default:
		s.icebergMethodNotAllowed(w, http.MethodDelete, http.MethodGet, http.MethodHead)
	}
}
func (s *Server) icebergTables(w http.ResponseWriter, r *http.Request, c, n string) {
	switch r.Method {
	case http.MethodPost:
		b, err := decodeIceberg(w, r)
		if err != nil {
			s.writeIcebergDecodeError(w, err)
			return
		}
		if !validIcebergCreateTable(b) {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		meta := map[string]any{"schema": b.Schema, "stage-create": b.StageCreate}
		if b.Location != nil {
			meta["location"] = *b.Location
		}
		if b.Properties != nil {
			meta["properties"] = b.Properties
		}
		if b.Spec != nil {
			meta["spec"] = b.Spec
		}
		if b.WriteOrder != nil {
			meta["write-order"] = b.WriteOrder
		}
		x, e := s.iceberg.CreateTable(r.Context(), c, n, b.Name, meta)
		if e == nil {
			s.writeJSON(w, 200, tableJSON(x))
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodGet:
		pageSize, cursor, err := parseIcebergPage(r, "table", c, n, 100)
		if err != nil {
			s.icebergErr(w, err)
			return
		}
		x, e := s.iceberg.ListTables(r.Context(), c, n, 0)
		if e != nil {
			s.icebergErr(w, e)
			return
		}
		start := sort.SearchStrings(x, cursor)
		for start < len(x) && x[start] <= cursor {
			start++
		}
		end := min(start+pageSize, len(x))
		out := make([]map[string]any, 0, end-start)
		for _, name := range x[start:end] {
			out = append(out, map[string]any{"namespace": []string{n}, "name": name})
		}
		response := map[string]any{"identifiers": out}
		if end < len(x) {
			response["next-page-token"] = encodeIcebergPageToken("table", c, n, x[end-1])
		}
		s.writeJSON(w, 200, response)
	default:
		s.icebergMethodNotAllowed(w, http.MethodGet, http.MethodPost)
	}
}

func validIcebergCreateTable(body icebergBody) bool {
	if strings.TrimSpace(body.Name) == "" || body.Schema == nil {
		return false
	}
	if body.Location != nil {
		location, err := url.ParseRequestURI(*body.Location)
		if err != nil || !location.IsAbs() {
			return false
		}
	}
	schemaType, ok := body.Schema["type"].(string)
	if !ok || schemaType != "struct" {
		return false
	}
	fields, ok := body.Schema["fields"].([]any)
	if !ok {
		return false
	}
	for _, raw := range fields {
		field, ok := raw.(map[string]any)
		if !ok || !validIcebergSchemaField(field) {
			return false
		}
	}
	if value, present := body.Schema["schema-id"]; present && !icebergJSONInteger(value) {
		return false
	}
	if value, present := body.Schema["identifier-field-ids"]; present {
		ids, ok := value.([]any)
		if !ok {
			return false
		}
		for _, id := range ids {
			if !icebergJSONInteger(id) {
				return false
			}
		}
	}
	for _, value := range body.Properties {
		if _, ok := value.(string); !ok {
			return false
		}
	}
	if body.Spec != nil && !validIcebergPartitionSpec(body.Spec) {
		return false
	}
	if body.WriteOrder != nil && !validIcebergWriteOrder(body.WriteOrder) {
		return false
	}
	return true
}

func validIcebergSchemaField(field map[string]any) bool {
	if !icebergJSONInteger(field["id"]) {
		return false
	}
	if _, ok := field["name"].(string); !ok {
		return false
	}
	if _, ok := field["required"].(bool); !ok {
		return false
	}
	if !validIcebergFieldType(field["type"]) {
		return false
	}
	if doc, present := field["doc"]; present {
		if _, ok := doc.(string); !ok {
			return false
		}
	}
	return true
}

func validIcebergFieldType(value any) bool {
	if _, ok := value.(string); ok {
		return true
	}
	typeDefinition, ok := value.(map[string]any)
	if !ok {
		return false
	}
	kind, ok := typeDefinition["type"].(string)
	if !ok {
		return false
	}
	switch kind {
	case "struct":
		_, ok := typeDefinition["fields"].([]any)
		return ok
	case "list":
		_, hasElement := typeDefinition["element"]
		_, requiredIsBool := typeDefinition["element-required"].(bool)
		return icebergJSONInteger(typeDefinition["element-id"]) && hasElement && requiredIsBool
	case "map":
		_, hasKey := typeDefinition["key"]
		_, hasValue := typeDefinition["value"]
		_, requiredIsBool := typeDefinition["value-required"].(bool)
		return icebergJSONInteger(typeDefinition["key-id"]) && hasKey && icebergJSONInteger(typeDefinition["value-id"]) && hasValue && requiredIsBool
	default:
		return false
	}
}

func validIcebergPartitionSpec(spec map[string]any) bool {
	fields, ok := spec["fields"].([]any)
	if !ok {
		return false
	}
	if value, present := spec["spec-id"]; present && !icebergJSONInteger(value) {
		return false
	}
	for _, raw := range fields {
		field, ok := raw.(map[string]any)
		if !ok || !icebergJSONInteger(field["source-id"]) {
			return false
		}
		if _, ok := field["transform"].(string); !ok {
			return false
		}
		if _, ok := field["name"].(string); !ok {
			return false
		}
		if value, present := field["field-id"]; present && !icebergJSONInteger(value) {
			return false
		}
	}
	return true
}

func validIcebergWriteOrder(order map[string]any) bool {
	fields, ok := order["fields"].([]any)
	if !ok {
		return false
	}
	if value, present := order["order-id"]; present && !icebergJSONInteger(value) {
		return false
	}
	for _, raw := range fields {
		field, ok := raw.(map[string]any)
		if !ok || !icebergJSONInteger(field["source-id"]) {
			return false
		}
		if _, ok := field["transform"].(string); !ok {
			return false
		}
		direction, ok := field["direction"].(string)
		if !ok || (direction != "asc" && direction != "desc") {
			return false
		}
		nullOrder, ok := field["null-order"].(string)
		if !ok || (nullOrder != "nulls-first" && nullOrder != "nulls-last") {
			return false
		}
	}
	return true
}

func icebergJSONInteger(value any) bool {
	number, ok := value.(json.Number)
	if !ok {
		return false
	}
	rational, ok := new(big.Rat).SetString(number.String())
	return ok && rational.IsInt()
}

func (s *Server) icebergTable(w http.ResponseWriter, r *http.Request, c, n, name string) {
	switch r.Method {
	case http.MethodHead:
		_, e := s.iceberg.GetTable(r.Context(), c, n, name)
		if e == nil {
			w.WriteHeader(204)
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodGet:
		x, e := s.iceberg.GetTable(r.Context(), c, n, name)
		if e == nil {
			s.writeJSON(w, 200, tableJSON(x))
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodPost:
		b, err := decodeIceberg(w, r)
		if err != nil {
			s.writeIcebergDecodeError(w, err)
			return
		}
		if !validIcebergCommit(b) {
			s.icebergErr(w, iceberg.ErrInvalid)
			return
		}
		x, e := s.iceberg.Commit(r.Context(), c, n, name, b.Requirements, b.Updates)
		if e == nil {
			s.writeJSON(w, 200, tableJSON(x))
		} else {
			s.icebergErr(w, e)
		}
	case http.MethodDelete:
		purge, err := parseIcebergPurgeRequested(r)
		if err != nil {
			s.icebergErr(w, err)
			return
		}
		e := s.iceberg.DeleteTable(r.Context(), c, n, name, purge)
		if e == nil {
			w.WriteHeader(204)
		} else {
			s.icebergErr(w, e)
		}
	default:
		s.icebergMethodNotAllowed(w, http.MethodDelete, http.MethodGet, http.MethodHead, http.MethodPost)
	}
}

func validIcebergCommit(body icebergBody) bool {
	if body.Requirements == nil || body.Updates == nil {
		return false
	}
	for _, raw := range body.Requirements {
		requirement, ok := raw.(map[string]any)
		if !ok || !nonEmptyIcebergString(requirement["type"]) {
			return false
		}
	}
	for _, raw := range body.Updates {
		update, ok := raw.(map[string]any)
		if !ok || !nonEmptyIcebergString(update["action"]) {
			return false
		}
	}
	return true
}

func nonEmptyIcebergString(value any) bool {
	text, ok := value.(string)
	return ok && strings.TrimSpace(text) != ""
}

func parseIcebergPurgeRequested(r *http.Request) (bool, error) {
	values, present := r.URL.Query()["purgeRequested"]
	if !present {
		return false, nil
	}
	if len(values) != 1 {
		return false, iceberg.ErrInvalid
	}
	switch values[0] {
	case "true", "True":
		return true, nil
	case "false", "False":
		return false, nil
	default:
		return false, iceberg.ErrInvalid
	}
}

func tableJSON(x iceberg.Table) map[string]any {
	return map[string]any{"metadata": x.Metadata, "metadata-location": x.Location}
}

func (s *Server) icebergMethodNotAllowed(w http.ResponseWriter, allowed ...string) {
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	s.writeIcebergError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", "Method not allowed")
}

func (s *Server) writeIcebergError(w http.ResponseWriter, status int, kind, message string) {
	s.writeJSON(w, status, map[string]any{"error": map[string]any{"code": status, "type": kind, "message": message}})
}

func (s *Server) icebergErr(w http.ResponseWriter, e error) {
	if status, kind, message, ok := iceberg.RemoteErrorDetails(e); ok {
		status, kind, message = normalizeRemoteIcebergError(status, kind, message)
		s.writeIcebergError(w, status, kind, message)
		return
	}
	status := 400
	kind := "InvalidRequest"
	message := e.Error()
	switch {
	case errors.Is(e, iceberg.ErrRemoteCatalog):
		status = http.StatusInternalServerError
		kind = "InternalServerError"
		message = "Internal server error"
	case errors.Is(e, iceberg.ErrCatalogExists):
		status = 409
		kind = "ResourceAlreadyExists"
		message = "The resource already exists"
	case errors.Is(e, iceberg.ErrCatalog):
		status = 404
		kind = "NoSuchCatalog"
	case errors.Is(e, iceberg.ErrNamespace):
		status = 404
		kind = "NoSuchNamespaceException"
		message = "Namespace not found"
	case errors.Is(e, iceberg.ErrTable):
		status = 404
		kind = "NoSuchTableException"
		message = "Table not found"
	case errors.Is(e, iceberg.ErrExists):
		status = 409
		kind = "AlreadyExistsException"
		message = "Table already exists"
	case errors.Is(e, iceberg.ErrConflict):
		status = 409
		kind = "CommitFailedException"
	case errors.Is(e, iceberg.ErrNotEmpty):
		kind = "IcebergResourceNotEmpty"
	}
	s.writeIcebergError(w, status, kind, message)
}

func normalizeRemoteIcebergError(status int, kind, message string) (int, string, string) {
	if kind != "" && message != "" {
		return status, kind, message
	}
	switch status {
	case http.StatusBadRequest:
		return status, "BadRequestException", "Bad request"
	case http.StatusUnauthorized:
		return status, "NotAuthorizedException", "Unauthorized"
	case http.StatusForbidden:
		return status, "NotAuthorizedException", "Forbidden"
	case http.StatusNotFound:
		return status, "NoSuchNamespaceException", "Not found"
	case http.StatusNotAcceptable:
		return status, "UnsupportedOperationException", "Unsupported operation"
	case http.StatusConflict:
		return status, "AlreadyExistsException", "Resource already exists"
	case 419:
		return status, "AuthenticationTimeoutException", "Authentication timeout"
	case http.StatusUnprocessableEntity:
		return status, "UnprocessableEntityException", "Unprocessable entity"
	case http.StatusServiceUnavailable:
		return status, "SlowDownException", "Service unavailable"
	default:
		return http.StatusInternalServerError, "InternalServerError", "Internal server error"
	}
}
