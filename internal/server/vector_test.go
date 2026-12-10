package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/vector"
)

func TestWriteVectorErrorPreservesNativeCodes(t *testing.T) {
	tests := []struct {
		err         error
		wantStatus  int
		wantName    string
		wantMessage string
	}{
		{&vector.ConflictError{Resource: "vector bucket", Name: "b"}, http.StatusConflict, "ConflictException", `vector bucket "b" already exists`},
		{&vector.QuotaError{Resource: "buckets", Limit: 10}, http.StatusBadRequest, "S3VectorMaxBucketsExceeded", "Maximum number of buckets exceeded. Max allowed is 10. Contact support to increase your limit."},
		{&vector.QuotaError{Resource: "indexes", Limit: 20}, http.StatusBadRequest, "S3VectorMaxIndexesExceeded", "Maximum number of indexes exceeded. Max allowed is 20. Contact support to increase your limit."},
		{&vector.BucketNotEmptyError{Name: "b"}, http.StatusBadRequest, "VectorBucketNotEmpty", `Vector Bucket "b" not empty`},
		{&vector.NotFoundError{Name: "missing"}, http.StatusNotFound, "NotFoundException", `resource "missing" not found`},
		{&vector.S3ProviderError{StatusCode: http.StatusForbidden, Code: "AccessDenied", Message: "denied"}, http.StatusForbidden, "AccessDenied", "denied"},
		{&vector.S3ProviderError{StatusCode: http.StatusBadRequest, Code: "InvalidParameter", Message: "invalid"}, http.StatusBadRequest, "InvalidParameter", "invalid"},
		{&vector.S3ProviderError{StatusCode: http.StatusInternalServerError, Code: "NoAvailableShard", Message: "none"}, http.StatusInternalServerError, "NoAvailableShard", "none"},
	}
	for _, tt := range tests {
		response := httptest.NewRecorder()
		(&Server{}).writeVectorError(response, tt.err)
		var body struct {
			StatusCode string `json:"statusCode"`
			Error      string `json:"error"`
			Code       string `json:"code"`
			Message    string `json:"message"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if response.Code != tt.wantStatus || body.StatusCode != fmt.Sprint(tt.wantStatus) || body.Error != tt.wantName || body.Code != tt.wantName || body.Message != tt.wantMessage {
			t.Fatalf("error %v => status=%d body=%s", tt.err, response.Code, response.Body.String())
		}
	}
}

func TestVectorNativeResponseGoldenSchemas(t *testing.T) {
	createdAt := time.Date(2026, time.September, 6, 8, 9, 10, 123456000, time.UTC)
	tests := []struct {
		name  string
		value any
		gold  string
	}{
		{
			name:  "GetVectorBucket",
			value: map[string]any{"vectorBucket": vectorBucketAPIResponse(vector.Bucket{Name: "bucket-a", CreatedAt: createdAt})},
			gold:  `{"vectorBucket":{"vectorBucketName":"bucket-a","creationTime":1788682150}}`,
		},
		{
			name: "ListVectorBuckets",
			value: map[string]any{"vectorBuckets": vectorBucketAPIResponses([]vector.Bucket{
				{Name: "bucket-a", CreatedAt: createdAt},
			})},
			gold: `{"vectorBuckets":[{"vectorBucketName":"bucket-a","creationTime":1788682150}]}`,
		},
		{
			name: "GetIndex",
			value: map[string]any{"index": vectorIndexAPIResponse(vector.Index{
				Bucket: "bucket-a", Name: "index-a", DataType: "float32", Dimension: 2,
				DistanceMetric: "cosine", NonFilterable: []string{"secret"}, CreatedAt: createdAt,
			})},
			gold: `{"index":{"indexName":"index-a","dataType":"float32","dimension":2,"distanceMetric":"cosine","metadataConfiguration":{"nonFilterableMetadataKeys":["secret"]},"vectorBucketName":"bucket-a","creationTime":1788682150}}`,
		},
		{
			name: "GetIndexWithoutMetadataConfiguration",
			value: map[string]any{"index": vectorIndexAPIResponse(vector.Index{
				Bucket: "bucket-a", Name: "index-a", DataType: "float32", Dimension: 2,
				DistanceMetric: "cosine", CreatedAt: createdAt,
			})},
			gold: `{"index":{"indexName":"index-a","dataType":"float32","dimension":2,"distanceMetric":"cosine","vectorBucketName":"bucket-a","creationTime":1788682150}}`,
		},
		{
			name: "ListIndexesUsesSummaryShape",
			value: map[string]any{"indexes": vectorIndexSummaryAPIResponses([]vector.Index{
				{Bucket: "bucket-a", Name: "index-a", DataType: "float32", Dimension: 2, DistanceMetric: "cosine", CreatedAt: createdAt},
			})},
			gold: `{"indexes":[{"indexName":"index-a","vectorBucketName":"bucket-a","creationTime":1788682150}]}`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			encoded, err := json.Marshal(test.value)
			if err != nil {
				t.Fatal(err)
			}
			if string(encoded) != test.gold {
				t.Fatalf("response = %s\nwant     = %s", encoded, test.gold)
			}
		})
	}
}

func TestDecodeVectorRequestStrictContract(t *testing.T) {
	tests := []struct {
		name string
		path string
		body string
	}{
		{"unknown endpoint field", "/vector/GetIndex", `{"vectorBucketName":"bucket","indexName":"index","unexpected":true}`},
		{"unknown nested field", "/vector/PutVectors", `{"vectorBucketName":"bucket","indexName":"index","vectors":[{"key":"k","data":{"float32":[1],"float64":[1]}}]}`},
		{"trailing JSON", "/vector/GetIndex", `{"vectorBucketName":"bucket","indexName":"index"}{}`},
		{"duplicate field", "/vector/GetIndex", `{"vectorBucketName":"bucket","indexName":"index","indexName":"other"}`},
		{"type coercion", "/vector/CreateIndex", `{"vectorBucketName":"bucket","indexName":"index","dataType":"float32","dimension":"2","distanceMetric":"cosine"}`},
		{"short index name", "/vector/GetIndex", `{"vectorBucketName":"bucket","indexName":"ab"}`},
		{"uppercase index name", "/vector/GetIndex", `{"vectorBucketName":"bucket","indexName":"Index"}`},
		{"missing query topK", "/vector/QueryVectors", `{"vectorBucketName":"bucket","indexName":"index","queryVector":{"float32":[1]}}`},
		{"unpaired segment", "/vector/ListVectors", `{"vectorBucketName":"bucket","indexName":"index","segmentCount":2}`},
		{"null metadata configuration", "/vector/CreateIndex", `{"vectorBucketName":"bucket","indexName":"index","dataType":"float32","dimension":2,"distanceMetric":"cosine","metadataConfiguration":null}`},
		{"null optional boolean", "/vector/ListVectors", `{"vectorBucketName":"bucket","indexName":"index","returnData":null}`},
		{"null optional string", "/vector/ListVectorBuckets", `{"prefix":null}`},
		{"null vector metadata", "/vector/PutVectors", `{"vectorBucketName":"bucket","indexName":"index","vectors":[{"key":"key","data":{"float32":[1]},"metadata":null}]}`},
		{"null query filter", "/vector/QueryVectors", `{"vectorBucketName":"bucket","indexName":"index","queryVector":{"float32":[1]},"topK":1,"filter":null}`},
		{"empty nonfilterable list", "/vector/CreateIndex", `{"vectorBucketName":"bucket","indexName":"index","dataType":"float32","dimension":2,"distanceMetric":"cosine","metadataConfiguration":{"nonFilterableMetadataKeys":[]}}`},
		{"duplicate nonfilterable keys", "/vector/CreateIndex", `{"vectorBucketName":"bucket","indexName":"index","dataType":"float32","dimension":2,"distanceMetric":"cosine","metadataConfiguration":{"nonFilterableMetadataKeys":["secret","secret"]}}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, test.path, strings.NewReader(test.body))
			status, err := decodeVectorRequest(httptest.NewRecorder(), request, &vectorRequest{})
			if err == nil || status != http.StatusBadRequest {
				t.Fatalf("decode status=%d error=%v", status, err)
			}
		})
	}

	valid := `{"vectorBucketName":"bucket","indexName":"index","dataType":"float32","dimension":4096,"distanceMetric":"cosine","metadataConfiguration":{"nonFilterableMetadataKeys":["secret"]}}`
	request := httptest.NewRequest(http.MethodPost, "/vector/CreateIndex", strings.NewReader(valid))
	var decoded vectorRequest
	if status, err := decodeVectorRequest(httptest.NewRecorder(), request, &decoded); err != nil || status != http.StatusOK || decoded.Dimension != 4096 {
		t.Fatalf("valid 4096-dimension contract status=%d body=%+v error=%v", status, decoded, err)
	}
}

func TestPutVectorsUsesTwentyMiBBodyLimit(t *testing.T) {
	largeMetadata := strings.Repeat("x", 9<<20)
	body := `{"vectorBucketName":"bucket","indexName":"index","vectors":[{"key":"k","data":{"float32":[1]},"metadata":{"payload":"` + largeMetadata + `"}}]}`
	request := httptest.NewRequest(http.MethodPost, "/vector/PutVectors", strings.NewReader(body))
	if status, err := decodeVectorRequest(httptest.NewRecorder(), request, &vectorRequest{}); err != nil || status != http.StatusOK {
		t.Fatalf("9MiB PutVectors body status=%d error=%v", status, err)
	}

	oversized := `{"vectorBucketName":"bucket","indexName":"index","vectors":[]}` + strings.Repeat(" ", 20<<20)
	request = httptest.NewRequest(http.MethodPost, "/vector/PutVectors", strings.NewReader(oversized))
	if status, err := decodeVectorRequest(httptest.NewRecorder(), request, &vectorRequest{}); err == nil || status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized PutVectors body status=%d error=%v", status, err)
	}
}

func TestVectorEmptySuccessHasNoJSONBody(t *testing.T) {
	response := httptest.NewRecorder()
	writeVectorEmpty(response)
	if response.Code != http.StatusOK || response.Body.Len() != 0 {
		t.Fatalf("empty vector success = status %d body %q", response.Code, response.Body.String())
	}
}

func TestVectorMaxResultsDistinguishesDefaultFromExplicitZero(t *testing.T) {
	if got, err := vectorMaxResults(nil); err != nil || got != 0 {
		t.Fatalf("omitted maxResults = %d, %v", got, err)
	}
	zero := 0
	if _, err := vectorMaxResults(&zero); !errors.Is(err, vector.ErrInvalid) {
		t.Fatalf("explicit zero maxResults error = %v", err)
	}
	fiveHundred := 500
	if got, err := vectorMaxResults(&fiveHundred); err != nil || got != fiveHundred {
		t.Fatalf("maxResults=500 = %d, %v", got, err)
	}
}

func TestVectorBearerAuthorizationRequiresServiceRole(t *testing.T) {
	const secret = "vector-jwt-secret"
	server := &Server{config: config.Config{JWTSecret: secret, JWTAlgorithm: "HS256"}, vectors: vector.New(nil)}
	for _, role := range []string{"anon", "authenticated", "service_role"} {
		t.Run(role, func(t *testing.T) {
			token, err := auth.MintRoleToken(secret, role)
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodPost, "/vector/CreateVectorBucket", strings.NewReader("{"))
			request.Header.Set("Authorization", "Bearer "+token)
			response := httptest.NewRecorder()
			server.handleVector(response, request)
			if role == "service_role" {
				// A malformed body is reached only after authentication succeeds;
				// avoid requiring a backing database in this authorization test.
				if response.Code != http.StatusBadRequest {
					t.Fatalf("service role status = %d, body=%q", response.Code, response.Body.String())
				}
				return
			}
			if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), `"error":"AccessDenied"`) {
				t.Fatalf("%s role status = %d, body=%q", role, response.Code, response.Body.String())
			}
		})
	}
}

func TestVectorSigV4AuthorizationRequiresS3VectorsScope(t *testing.T) {
	const (
		accessKey = "vector-access"
		secret    = "vector-secret"
	)
	server := &Server{config: config.Config{S3ProtocolAccessKeyID: accessKey, S3ProtocolAccessKeySecret: secret}, vectors: vector.New(nil)}
	for _, service := range []string{"s3vectors", "s3"} {
		t.Run(service, func(t *testing.T) {
			request := signedVectorSigV4Request(t, accessKey, secret, service, "")
			response := httptest.NewRecorder()
			server.handleVector(response, request)
			if service == "s3vectors" {
				if response.Code != http.StatusBadRequest {
					t.Fatalf("s3vectors request status = %d, body=%q", response.Code, response.Body.String())
				}
				return
			}
			if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), `"error":"AccessDenied"`) {
				t.Fatalf("s3-scoped request status = %d, body=%q", response.Code, response.Body.String())
			}
		})
	}
}

func TestVectorSigV4TemporaryCredentialsStillRequireServiceRole(t *testing.T) {
	const (
		tenantID = "tenant-a"
		anonKey  = "tenant-anon-key"
		jwtKey   = "tenant-jwt-secret"
	)
	server := &Server{config: config.Config{TenantID: tenantID, AnonKey: anonKey, JWTSecret: jwtKey, JWTAlgorithm: "HS256"}, vectors: vector.New(nil)}
	for _, role := range []string{"authenticated", "service_role"} {
		t.Run(role, func(t *testing.T) {
			token, err := auth.MintRoleToken(jwtKey, role)
			if err != nil {
				t.Fatal(err)
			}
			request := signedVectorSigV4Request(t, tenantID, anonKey, "s3vectors", token)
			response := httptest.NewRecorder()
			server.handleVector(response, request)
			if role == "service_role" {
				if response.Code != http.StatusBadRequest {
					t.Fatalf("service-role temporary credentials status = %d, body=%q", response.Code, response.Body.String())
				}
				return
			}
			if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), `"error":"AccessDenied"`) {
				t.Fatalf("authenticated temporary credentials status = %d, body=%q", response.Code, response.Body.String())
			}
		})
	}
}

func signedVectorSigV4Request(t *testing.T, accessKey, secret, service, sessionToken string) *http.Request {
	t.Helper()
	payload := []byte("{")
	sum := sha256.Sum256(payload)
	payloadHash := fmt.Sprintf("%x", sum[:])
	request := httptest.NewRequest(http.MethodPost, "http://storage.example/vector/CreateVectorBucket", bytes.NewReader(payload))
	request.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if err := v4.NewSigner().SignHTTP(t.Context(), aws.Credentials{
		AccessKeyID:     accessKey,
		SecretAccessKey: secret,
		SessionToken:    sessionToken,
	}, request, payloadHash, service, "us-east-1", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	return request
}
