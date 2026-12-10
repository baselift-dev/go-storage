package server

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/s3auth"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

type vectorRequest struct {
	VectorBucketName      string `json:"vectorBucketName"`
	IndexName             string `json:"indexName"`
	IndexARN              string `json:"indexArn"`
	DataType              string `json:"dataType"`
	Dimension             int    `json:"dimension"`
	DistanceMetric        string `json:"distanceMetric"`
	MetadataConfiguration *struct {
		NonFilterableMetadataKeys []string `json:"nonFilterableMetadataKeys"`
	} `json:"metadataConfiguration"`
	Prefix         string        `json:"prefix"`
	NextToken      string        `json:"nextToken"`
	MaxResults     *int          `json:"maxResults"`
	ReturnData     bool          `json:"returnData"`
	ReturnMetadata bool          `json:"returnMetadata"`
	ReturnDistance bool          `json:"returnDistance"`
	SegmentCount   *int          `json:"segmentCount"`
	SegmentIndex   *int          `json:"segmentIndex"`
	Keys           []string      `json:"keys"`
	Vectors        []vectorInput `json:"vectors"`
	QueryVector    *struct {
		Float32 []float64 `json:"float32"`
	} `json:"queryVector"`
	Filter map[string]any `json:"filter"`
	TopK   *int           `json:"topK"`
}
type vectorInput struct {
	Key  string `json:"key"`
	Data *struct {
		Float32 []float64 `json:"float32"`
	} `json:"data"`
	Metadata map[string]any `json:"metadata"`
}

type vectorBucketResponse struct {
	VectorBucketName string `json:"vectorBucketName"`
	CreationTime     int64  `json:"creationTime"`
}

type vectorMetadataConfiguration struct {
	NonFilterableMetadataKeys []string `json:"nonFilterableMetadataKeys"`
}

type vectorIndexResponse struct {
	IndexName             string                       `json:"indexName"`
	DataType              string                       `json:"dataType"`
	Dimension             int                          `json:"dimension"`
	DistanceMetric        string                       `json:"distanceMetric"`
	MetadataConfiguration *vectorMetadataConfiguration `json:"metadataConfiguration,omitempty"`
	VectorBucketName      string                       `json:"vectorBucketName"`
	CreationTime          int64                        `json:"creationTime"`
}

type vectorIndexSummaryResponse struct {
	IndexName        string `json:"indexName"`
	VectorBucketName string `json:"vectorBucketName"`
	CreationTime     int64  `json:"creationTime"`
}

func (s *Server) handleVector(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	if sessionToken := s3ProtocolSessionToken(r); sessionToken != "" {
		r = r.WithContext(database.WithRequestJWT(r.Context(), sessionToken))
	}
	if !s.authorizeVector(w, r) {
		return
	}
	var body vectorRequest
	status, decodeErr := decodeVectorRequest(w, r, &body)
	if decodeErr != nil {
		s.writeError(w, status, http.StatusText(status), "InvalidRequest", decodeErr.Error())
		return
	}
	var err error
	switch r.URL.Path {
	case "/vector/CreateVectorBucket":
		err = s.vectors.CreateBucket(r.Context(), body.VectorBucketName)
		if err == nil {
			writeVectorEmpty(w)
		}
	case "/vector/DeleteVectorBucket":
		err = s.vectors.DeleteBucket(r.Context(), body.VectorBucketName)
		if err == nil {
			writeVectorEmpty(w)
		}
	case "/vector/GetVectorBucket":
		var result vector.Bucket
		result, err = s.vectors.GetBucket(r.Context(), body.VectorBucketName)
		if err == nil {
			s.writeJSON(w, http.StatusOK, map[string]any{"vectorBucket": vectorBucketAPIResponse(result)})
		}
	case "/vector/ListVectorBuckets":
		var result []vector.Bucket
		var next string
		var maxResults int
		maxResults, err = vectorMaxResults(body.MaxResults)
		if err == nil {
			result, next, err = s.vectors.ListBuckets(r.Context(), body.Prefix, body.NextToken, maxResults)
		}
		if err == nil {
			response := map[string]any{"vectorBuckets": vectorBucketAPIResponses(result)}
			if next != "" {
				response["nextToken"] = next
			}
			s.writeJSON(w, http.StatusOK, response)
		}
	case "/vector/CreateIndex":
		var nonFilterable []string
		if body.MetadataConfiguration != nil {
			nonFilterable = body.MetadataConfiguration.NonFilterableMetadataKeys
		}
		err = s.vectors.CreateIndex(r.Context(), vector.Index{Bucket: body.VectorBucketName, Name: body.IndexName, DataType: body.DataType, Dimension: body.Dimension, DistanceMetric: body.DistanceMetric, NonFilterable: nonFilterable})
		if err == nil {
			writeVectorEmpty(w)
		}
	case "/vector/DeleteIndex":
		err = s.vectors.DeleteIndex(r.Context(), body.VectorBucketName, body.IndexName)
		if err == nil {
			writeVectorEmpty(w)
		}
	case "/vector/GetIndex":
		var result vector.Index
		result, err = s.vectors.GetIndex(r.Context(), body.VectorBucketName, body.IndexName)
		if err == nil {
			s.writeJSON(w, http.StatusOK, map[string]any{"index": vectorIndexAPIResponse(result)})
		}
	case "/vector/ListIndexes":
		var result []vector.Index
		var next string
		var maxResults int
		maxResults, err = vectorMaxResults(body.MaxResults)
		if err == nil {
			result, next, err = s.vectors.ListIndexes(r.Context(), body.VectorBucketName, body.Prefix, body.NextToken, maxResults)
		}
		if err == nil {
			response := map[string]any{"indexes": vectorIndexSummaryAPIResponses(result)}
			if next != "" {
				response["nextToken"] = next
			}
			s.writeJSON(w, http.StatusOK, response)
		}
	case "/vector/PutVectors":
		items := make([]vector.Item, len(body.Vectors))
		for i, item := range body.Vectors {
			items[i] = vector.Item{Key: item.Key, Data: item.Data.Float32, Metadata: item.Metadata}
		}
		err = s.vectors.Put(r.Context(), body.VectorBucketName, body.IndexName, items)
		if err == nil {
			writeVectorEmpty(w)
		}
	case "/vector/ListVectors":
		var result []vector.Item
		var next string
		var maxResults int
		maxResults, err = vectorMaxResults(body.MaxResults)
		if err == nil {
			segmentCount, segmentIndex := vectorSegments(body.SegmentCount, body.SegmentIndex)
			result, next, err = s.vectors.List(r.Context(), body.VectorBucketName, body.IndexName, body.NextToken, maxResults, segmentCount, segmentIndex, body.ReturnData, body.ReturnMetadata)
		}
		if err == nil {
			response := map[string]any{"vectors": vectorResponse(result, body.ReturnData, body.ReturnMetadata)}
			if next != "" {
				response["nextToken"] = next
			}
			s.writeJSON(w, http.StatusOK, response)
		}
	case "/vector/GetVectors":
		var result []vector.Item
		result, err = s.vectors.Get(r.Context(), body.VectorBucketName, body.IndexName, body.Keys, body.ReturnData, body.ReturnMetadata)
		if err == nil {
			s.writeJSON(w, http.StatusOK, map[string]any{"vectors": vectorResponse(result, body.ReturnData, body.ReturnMetadata)})
		}
	case "/vector/QueryVectors":
		var result []vector.Item
		var metric string
		result, metric, err = s.vectors.Query(r.Context(), body.VectorBucketName, body.IndexName, body.QueryVector.Float32, body.Filter, *body.TopK, body.ReturnMetadata, body.ReturnDistance)
		if err == nil {
			s.writeJSON(w, http.StatusOK, map[string]any{"distanceMetric": metric, "vectors": vectorResponse(result, false, body.ReturnMetadata)})
		}
	case "/vector/DeleteVectors":
		err = s.vectors.Delete(r.Context(), body.VectorBucketName, body.IndexName, body.Keys)
		if err == nil {
			writeVectorEmpty(w)
		}
	default:
		s.writeError(w, http.StatusNotFound, "404", "not_found", "Route not found")
		return
	}
	if err != nil {
		s.writeVectorError(w, err)
	}
}

func writeVectorEmpty(w http.ResponseWriter) { w.WriteHeader(http.StatusOK) }

func vectorSegments(count, index *int) (int, int) {
	if count == nil || index == nil {
		return 0, 0
	}
	return *count, *index
}

func vectorMaxResults(value *int) (int, error) {
	if value == nil {
		return 0, nil
	}
	if *value < 1 {
		return 0, vector.ErrInvalid
	}
	return *value, nil
}

func vectorBucketAPIResponse(bucket vector.Bucket) vectorBucketResponse {
	return vectorBucketResponse{
		VectorBucketName: bucket.Name,
		CreationTime:     bucket.CreatedAt.Unix(),
	}
}

func vectorBucketAPIResponses(buckets []vector.Bucket) []vectorBucketResponse {
	response := make([]vectorBucketResponse, len(buckets))
	for i, bucket := range buckets {
		response[i] = vectorBucketAPIResponse(bucket)
	}
	return response
}

func vectorIndexAPIResponse(index vector.Index) vectorIndexResponse {
	response := vectorIndexResponse{
		IndexName:        index.Name,
		DataType:         index.DataType,
		Dimension:        index.Dimension,
		DistanceMetric:   index.DistanceMetric,
		VectorBucketName: index.Bucket,
		CreationTime:     index.CreatedAt.Unix(),
	}
	if len(index.NonFilterable) > 0 {
		response.MetadataConfiguration = &vectorMetadataConfiguration{
			NonFilterableMetadataKeys: index.NonFilterable,
		}
	}
	return response
}

func vectorIndexSummaryAPIResponses(indexes []vector.Index) []vectorIndexSummaryResponse {
	response := make([]vectorIndexSummaryResponse, len(indexes))
	for i, index := range indexes {
		response[i] = vectorIndexSummaryResponse{
			IndexName:        index.Name,
			VectorBucketName: index.Bucket,
			CreationTime:     index.CreatedAt.Unix(),
		}
	}
	return response
}

// authorizeVector mirrors native Storage's vector route plugin chain:
// service-role Bearer JWTs are accepted directly, while SigV4 requests must
// use the s3vectors service scope and then resolve to service-role claims.
// In particular, an ordinary S3 signature or a dynamic S3 credential carrying
// anon/authenticated claims must never gain access to Super-user vector SQL.
func (s *Server) authorizeVector(w http.ResponseWriter, r *http.Request) bool {
	authorization := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(authorization), "bearer ") {
		claims, ok := s.claims(w, r)
		return ok && s.requireVectorServiceRole(w, claims)
	}

	sessionToken := s3ProtocolSessionToken(r)
	accessKey, secret, claims, found := s.resolveS3RequestCredentials(r.Context(), s3auth.AccessKey(r), sessionToken)
	if !found {
		s.writeError(w, http.StatusForbidden, "403", "AccessDenied", "Missing or invalid S3 Protocol credentials.")
		return false
	}
	if err := s3auth.VerifyForServiceForwarded(r, accessKey, secret, s3auth.ServiceS3Vectors, s.s3Forwarded(r)); err != nil {
		s.writeError(w, http.StatusForbidden, "403", "AccessDenied", "The request signature we calculated does not match the signature you provided.")
		return false
	}
	if sessionToken != "" {
		var err error
		claims, err = s.parseBearer("Bearer " + sessionToken)
		if err != nil {
			s.writeError(w, http.StatusForbidden, "403", "AccessDenied", "The S3 session token is not a valid tenant JWT.")
			return false
		}
	}
	return s.requireVectorServiceRole(w, claims)
}

func (s *Server) requireVectorServiceRole(w http.ResponseWriter, claims auth.Claims) bool {
	if claims.IsServiceRole() {
		return true
	}
	s.writeError(w, http.StatusForbidden, "403", "AccessDenied", "Access denied: Invalid role")
	return false
}

func vectorResponse(items []vector.Item, includeData, includeMetadata bool) []map[string]any {
	output := make([]map[string]any, len(items))
	for i, item := range items {
		value := map[string]any{"key": item.Key}
		if includeData {
			value["data"] = map[string]any{"float32": item.Data}
		}
		if includeMetadata {
			value["metadata"] = item.Metadata
		}
		if item.Distance != nil {
			value["distance"] = *item.Distance
		}
		output[i] = value
	}
	return output
}
func (s *Server) writeVectorError(w http.ResponseWriter, err error) {
	var providerError *vector.S3ProviderError
	switch {
	case errors.As(err, &providerError):
		status := providerError.StatusCode
		if status < 400 || status > 599 {
			status = http.StatusInternalServerError
		}
		code := providerError.Code
		if code == "" {
			code = "InternalError"
		}
		s.writeErrorCode(w, status, strconv.Itoa(status), code, providerError.Error(), code)
	case errors.Is(err, vector.ErrNotFound):
		s.writeErrorCode(w, http.StatusNotFound, "404", "NotFoundException", err.Error(), "NotFoundException")
	case errors.Is(err, vector.ErrConflict):
		s.writeErrorCode(w, http.StatusConflict, "409", "ConflictException", err.Error(), "ConflictException")
	case errors.Is(err, vector.ErrMaxBucketsExceeded):
		s.writeErrorCode(w, http.StatusBadRequest, "400", "S3VectorMaxBucketsExceeded", err.Error(), "S3VectorMaxBucketsExceeded")
	case errors.Is(err, vector.ErrMaxIndexesExceeded):
		s.writeErrorCode(w, http.StatusBadRequest, "400", "S3VectorMaxIndexesExceeded", err.Error(), "S3VectorMaxIndexesExceeded")
	case errors.Is(err, vector.ErrBucketNotEmpty):
		s.writeErrorCode(w, http.StatusBadRequest, "400", "VectorBucketNotEmpty", err.Error(), "VectorBucketNotEmpty")
	default:
		s.writeError(w, http.StatusBadRequest, "400", "InvalidRequest", err.Error())
	}
}
