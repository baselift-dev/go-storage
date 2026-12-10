package vector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3vectors"
)

type noopS3Store struct{}

func (noopS3Store) CreateIndex(context.Context, string, string, Index) error { return nil }
func (noopS3Store) DeleteIndex(context.Context, string, string) error        { return nil }
func (noopS3Store) Put(context.Context, string, string, []Item) error        { return nil }
func (noopS3Store) List(context.Context, string, string, string, int, int, int, bool, bool) ([]Item, string, error) {
	return nil, "", nil
}
func (noopS3Store) Get(context.Context, string, string, []string, bool, bool) ([]Item, error) {
	return nil, nil
}
func (noopS3Store) Delete(context.Context, string, string, []string) error { return nil }
func (noopS3Store) Query(context.Context, string, string, []float64, map[string]any, int, bool, bool) ([]Item, string, error) {
	return nil, "", nil
}

func newHTTPTestS3Store(endpoint string) *awsS3Store {
	client := s3vectors.New(s3vectors.Options{
		Region:       "us-east-1",
		Credentials:  aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider("test-access", "test-secret", "")),
		BaseEndpoint: aws.String(endpoint),
		Retryer:      aws.NopRetryer{},
	})
	return &awsS3Store{client: client}
}

func TestAWSS3StoreHTTPContract(t *testing.T) {
	type requestRecord struct {
		body          map[string]any
		authorization string
	}
	var mu sync.Mutex
	requests := map[string][]requestRecord{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		decoder := json.NewDecoder(r.Body)
		decoder.UseNumber()
		var body map[string]any
		if err := decoder.Decode(&body); err != nil {
			t.Errorf("decode %s request: %v", r.URL.Path, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		requests[r.URL.Path] = append(requests[r.URL.Path], requestRecord{body: body, authorization: r.Header.Get("Authorization")})
		call := len(requests[r.URL.Path])
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Amzn-Requestid", "request-id")
		switch r.URL.Path {
		case "/CreateIndex":
			_, _ = io.WriteString(w, `{"indexArn":"arn:aws:s3vectors:us-east-1:123:index/test"}`)
		case "/ListVectors":
			if call == 1 {
				_, _ = io.WriteString(w, `{"vectors":[{"key":"vector-a","data":{"float32":[1,2]},"metadata":{"kind":"red"}}],"nextToken":"opaque/+=token"}`)
			} else {
				_, _ = io.WriteString(w, `{"vectors":[]}`)
			}
		case "/GetVectors":
			_, _ = io.WriteString(w, `{"vectors":[{"key":"vector-a","data":{"float32":[1,2]},"metadata":{"kind":"red"}}]}`)
		case "/QueryVectors":
			_, _ = io.WriteString(w, `{"distanceMetric":"cosine","vectors":[{"key":"vector-a","distance":0.25,"metadata":{"kind":"red"}}]}`)
		default:
			_, _ = io.WriteString(w, `{}`)
		}
	}))
	defer server.Close()

	store := newHTTPTestS3Store(server.URL)
	ctx := t.Context()
	index := Index{DataType: "float32", Dimension: 2, DistanceMetric: "cosine", NonFilterable: []string{"private"}}
	if err := store.CreateIndex(ctx, "physical-bucket", "tenant-index", index); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "physical-bucket", "tenant-index", []Item{{
		Key: "vector-a", Data: []float64{1, 2},
		Metadata: map[string]any{"kind": "red", "unsafe": json.Number("9007199254740993")},
	}}); err != nil {
		t.Fatal(err)
	}
	page, next, err := store.List(ctx, "physical-bucket", "tenant-index", "", 7, 4, 2, true, true)
	if err != nil || len(page) != 1 || page[0].Key != "vector-a" || len(page[0].Data) != 2 || page[0].Metadata["kind"] != "red" || next != "opaque/+=token" {
		t.Fatalf("first List() = %+v, next=%q, err=%v", page, next, err)
	}
	page, next, err = store.List(ctx, "physical-bucket", "tenant-index", next, 7, 4, 2, true, true)
	if err != nil || len(page) != 0 || next != "" {
		t.Fatalf("second List() = %+v, next=%q, err=%v", page, next, err)
	}
	got, err := store.Get(ctx, "physical-bucket", "tenant-index", []string{"vector-a"}, true, true)
	if err != nil || len(got) != 1 || got[0].Key != "vector-a" || got[0].Metadata["kind"] != "red" {
		t.Fatalf("Get() = %+v, err=%v", got, err)
	}
	filter := map[string]any{"$and": []any{
		map[string]any{"kind": "red"},
		map[string]any{"score": map[string]any{"$gte": json.Number("1e3")}},
	}}
	queried, metric, err := store.Query(ctx, "physical-bucket", "tenant-index", []float64{1, 2}, filter, 3, true, true)
	if err != nil || metric != "cosine" || len(queried) != 1 || queried[0].Distance == nil || *queried[0].Distance != 0.25 || queried[0].Metadata["kind"] != "red" {
		t.Fatalf("Query() = %+v, metric=%q, err=%v", queried, metric, err)
	}
	if err := store.Delete(ctx, "physical-bucket", "tenant-index", []string{"vector-a"}); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteIndex(ctx, "physical-bucket", "tenant-index"); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	for _, operation := range []string{"/CreateIndex", "/PutVectors", "/ListVectors", "/GetVectors", "/QueryVectors", "/DeleteVectors", "/DeleteIndex"} {
		if len(requests[operation]) == 0 {
			t.Errorf("official SDK did not call %s", operation)
			continue
		}
		if !strings.Contains(requests[operation][0].authorization, "/s3vectors/aws4_request") {
			t.Errorf("%s Authorization = %q", operation, requests[operation][0].authorization)
		}
	}
	create := requests["/CreateIndex"][0].body
	if create["vectorBucketName"] != "physical-bucket" || create["indexName"] != "tenant-index" || create["dimension"] != json.Number("2") {
		t.Errorf("CreateIndex request = %#v", create)
	}
	metadataConfiguration, ok := create["metadataConfiguration"].(map[string]any)
	if !ok || len(metadataConfiguration["nonFilterableMetadataKeys"].([]any)) != 1 {
		t.Errorf("CreateIndex metadata configuration = %#v", create["metadataConfiguration"])
	}
	putVectors := requests["/PutVectors"][0].body["vectors"].([]any)
	putMetadata := putVectors[0].(map[string]any)["metadata"].(map[string]any)
	if putMetadata["unsafe"] != json.Number("9007199254740992") {
		t.Errorf("PutVectors JS-number normalization = %#v", putMetadata["unsafe"])
	}
	firstList := requests["/ListVectors"][0].body
	secondList := requests["/ListVectors"][1].body
	if firstList["maxResults"] != json.Number("7") || firstList["segmentCount"] != json.Number("4") || firstList["segmentIndex"] != json.Number("2") || secondList["nextToken"] != "opaque/+=token" {
		t.Errorf("ListVectors pagination/segment requests = %#v / %#v", firstList, secondList)
	}
	queryFilter := requests["/QueryVectors"][0].body["filter"].(map[string]any)
	and := queryFilter["$and"].([]any)
	score := and[1].(map[string]any)["score"].(map[string]any)
	if score["$gte"] != json.Number("1000") {
		t.Errorf("QueryVectors filter = %#v", queryFilter)
	}
}

func TestAWSS3StoreErrorContract(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		awsCode    string
		want       error
		wantCode   string
		wantStatus int
	}{
		{name: "conflict", status: 409, awsCode: "ConflictException", want: ErrConflict},
		{name: "access denied", status: 403, awsCode: "AccessDeniedException", want: ErrAccessDenied, wantCode: "AccessDenied", wantStatus: 403},
		{name: "not found", status: 404, awsCode: "NotFoundException", want: ErrNotFound},
		{name: "validation", status: 400, awsCode: "ValidationException", want: ErrInvalid, wantCode: "InvalidParameter", wantStatus: 400},
		{name: "unknown provider failure", status: 500, awsCode: "InternalServerException", want: ErrProviderFailure, wantCode: "InternalError", wantStatus: 500},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Amzn-Errortype", test.awsCode)
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, `{"message":"upstream detail"}`)
			}))
			defer server.Close()

			err := newHTTPTestS3Store(server.URL).Put(t.Context(), "bucket", "index", []Item{{Key: "key", Data: []float64{1}}})
			if !errors.Is(err, test.want) {
				t.Fatalf("error = %T %v, want errors.Is(%v)", err, err, test.want)
			}
			if test.wantCode != "" {
				var provider *S3ProviderError
				if !errors.As(err, &provider) || provider.Code != test.wantCode || provider.StatusCode != test.wantStatus {
					t.Fatalf("provider error = %#v", provider)
				}
			}
		})
	}
}

func TestAWSS3StoreRejectsFloat32OverflowBeforeRequest(t *testing.T) {
	store := &awsS3Store{client: nil}
	err := store.Put(t.Context(), "bucket", "index", []Item{{Key: "key", Data: []float64{1e300}}})
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("float32 overflow error = %v", err)
	}
}
