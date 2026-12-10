package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/blob"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

type rejectPutStore struct{ blob.Store }

func (rejectPutStore) Put(context.Context, string, io.Reader, int64, string, map[string]string) (string, error) {
	return "", errors.New("unexpected blob Put for empty TUS creation request")
}

func TestTUSCustomRouteReturnsAbsoluteLocationIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// A normal (zero-body) TUS create must allocate metadata only; it must not
	// synthesize an empty creation-with-upload blob operation.
	service := storage.New(db, rejectPutStore{Store: fileStore}, "tus-location-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	bucket := "tus-location-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `delete from storage.tus_uploads where bucket_id=$1; delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})
	const secret = "tus-location-jwt-secret"
	token, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Config{
		JWTSecret: secret, JWTAlgorithm: "HS256", TUSURLPath: "/edge/tus",
		StoragePublicURL: "https://storage.example.test/ignored-prefix",
	}, service)
	encode := func(value string) string { return base64.StdEncoding.EncodeToString([]byte(value)) }
	request := httptest.NewRequest(http.MethodPost, "http://internal.invalid/edge/tus", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Tus-Resumable", "1.0.0")
	request.Header.Set("Upload-Length", "3")
	request.Header.Set("Upload-Metadata", "bucketName "+encode(bucket)+",objectName "+encode("custom.txt")+",contentType "+encode("text/plain"))
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("custom TUS create status=%d body=%q", response.Code, response.Body.String())
	}
	location := response.Header().Get("Location")
	if !strings.HasPrefix(location, "https://storage.example.test/edge/tus/") {
		t.Fatalf("custom TUS Location=%q", location)
	}
	if _, err := uuid.Parse(strings.TrimPrefix(location, "https://storage.example.test/edge/tus/")); err != nil {
		t.Fatalf("custom TUS Location ID=%q: %v", location, err)
	}
	for _, path := range []string{"/upload/resumable", "/edge/tus-other"} {
		unmatched := httptest.NewRecorder()
		server.Handler().ServeHTTP(unmatched, httptest.NewRequest(http.MethodOptions, path, nil))
		if unmatched.Code != http.StatusNotFound {
			t.Fatalf("unmatched TUS path %q status=%d", path, unmatched.Code)
		}
	}
}

// This test owns one uniquely named bucket in GO_STORAGE_TEST_DATABASE_URL.
func TestRESTMultipartAndSignedMultipartUploadIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const tenant = "rest-multipart-tenant"
	service := storage.New(db, fileStore, tenant)
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	bucket := "rest-multipart-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	const jwtSecret = "multipart-integration-jwt-secret"
	bearer, err := auth.MintRoleToken(jwtSecret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	imgproxyRequests := make(chan string, 1)
	imgproxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		imgproxyRequests <- r.URL.Path
		w.Header().Set("Content-Type", "image/png")
		_, _ = io.WriteString(w, "rendered")
	}))
	defer imgproxy.Close()
	server := New(config.Config{
		JWTSecret:                       jwtSecret,
		JWTAlgorithm:                    "HS256",
		ImageTransformationEnabled:      true,
		ImageTransformationLimitMinSize: 1,
		ImageTransformationLimitMaxSize: 2000,
		ImgproxyURL:                     imgproxy.URL,
		RenderSourceURL:                 "http://storage.internal",
	}, service)

	ordinaryBody, ordinaryContentType := multipartUploadBody(t, "abc", map[string]string{
		"cacheControl": "60",
		"contentType":  "text/custom",
		"metadata":     `{"owner":"alice","kind":"ordinary"}`,
	})
	ordinaryRequest := httptest.NewRequest(http.MethodPost, "/object/"+bucket+"/ordinary.txt", ordinaryBody)
	ordinaryRequest.Header.Set("Authorization", "Bearer "+bearer)
	ordinaryRequest.Header.Set("Content-Type", ordinaryContentType)
	ordinaryRequest.Header.Set("X-Robots-Tag", "noindex, nofollow")
	ordinaryResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(ordinaryResponse, ordinaryRequest)
	if ordinaryResponse.Code != http.StatusOK {
		t.Fatalf("ordinary multipart status=%d body=%q", ordinaryResponse.Code, ordinaryResponse.Body.String())
	}
	assertMultipartObject(t, service, claims, bucket, "ordinary.txt", "abc", "text/custom", "max-age=60", "ordinary")
	ordinaryGet := httptest.NewRequest(http.MethodGet, "/object/"+bucket+"/ordinary.txt", nil)
	ordinaryGet.Header.Set("Authorization", "Bearer "+bearer)
	ordinaryGetResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(ordinaryGetResponse, ordinaryGet)
	if ordinaryGetResponse.Code != http.StatusOK || ordinaryGetResponse.Header().Get("X-Robots-Tag") != "noindex, nofollow" {
		t.Fatalf("ordinary X-Robots-Tag status=%d header=%q", ordinaryGetResponse.Code, ordinaryGetResponse.Header().Get("X-Robots-Tag"))
	}
	invalidRobotsBody, invalidRobotsContentType := multipartUploadBody(t, "blocked", nil)
	invalidRobots := httptest.NewRequest(http.MethodPost, "/object/"+bucket+"/invalid-robots.txt", invalidRobotsBody)
	invalidRobots.Header.Set("Authorization", "Bearer "+bearer)
	invalidRobots.Header.Set("Content-Type", invalidRobotsContentType)
	invalidRobots.Header.Set("X-Robots-Tag", "not-a-rule")
	invalidRobotsResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(invalidRobotsResponse, invalidRobots)
	if invalidRobotsResponse.Code != http.StatusBadRequest || !strings.Contains(invalidRobotsResponse.Body.String(), "invalid_x_robots_tag") {
		t.Fatalf("invalid robots status=%d body=%q", invalidRobotsResponse.Code, invalidRobotsResponse.Body.String())
	}

	signImageRequest := httptest.NewRequest(http.MethodPost, "/object/sign/"+bucket+"/ordinary.txt", strings.NewReader(`{"expiresIn":60,"transform":{"width":32,"resize":"contain"}}`))
	signImageRequest.Header.Set("Authorization", "Bearer "+bearer)
	signImageResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(signImageResponse, signImageRequest)
	if signImageResponse.Code != http.StatusOK {
		t.Fatalf("sign transformed image status=%d body=%q", signImageResponse.Code, signImageResponse.Body.String())
	}
	var signedImage struct {
		SignedURL string `json:"signedURL"`
	}
	if err := json.Unmarshal(signImageResponse.Body.Bytes(), &signedImage); err != nil || !strings.HasPrefix(signedImage.SignedURL, "/render/image/sign/") {
		t.Fatalf("transformed signed URL=%q err=%v", signedImage.SignedURL, err)
	}
	// A query-string width change must not override the transform protected by
	// the token. The fake imgproxy records the canonical path it receives.
	renderRequest := httptest.NewRequest(http.MethodGet, signedImage.SignedURL+"&width=4096", nil)
	renderResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(renderResponse, renderRequest)
	if renderResponse.Code != http.StatusOK || renderResponse.Body.String() != "rendered" {
		t.Fatalf("signed render status=%d body=%q", renderResponse.Code, renderResponse.Body.String())
	}
	imgproxyPath := <-imgproxyRequests
	if !strings.Contains(imgproxyPath, "/width:32/resizing_type:fit/") || strings.Contains(imgproxyPath, "4096") {
		t.Fatalf("signed render was not bound to token transformation: %q", imgproxyPath)
	}

	signRequest := httptest.NewRequest(http.MethodPost, "/object/upload/sign/"+bucket+"/signed.txt", nil)
	signRequest.Header.Set("Authorization", "Bearer "+bearer)
	signResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(signResponse, signRequest)
	if signResponse.Code != http.StatusOK {
		t.Fatalf("sign upload status=%d body=%q", signResponse.Code, signResponse.Body.String())
	}
	var signed struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(signResponse.Body.Bytes(), &signed); err != nil || signed.Token == "" {
		t.Fatalf("signed upload response=%q err=%v", signResponse.Body.String(), err)
	}
	signingKey, err := server.objectSigningKey(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	signedClaims, err := auth.VerifyObjectTokenClaimsWithKey(signed.Token, signingKey, bucket+"/signed.txt", "upload")
	if err != nil || signedClaims.Exp-signedClaims.Iat != 60 {
		t.Fatalf("signed upload token lifetime=%d err=%v", signedClaims.Exp-signedClaims.Iat, err)
	}
	signedBody, signedContentType := multipartUploadBody(t, "xyz", map[string]string{
		"cacheControl": "120",
		"contentType":  "application/x-signed",
		"userMetadata": `{"owner":"bob","kind":"signed"}`,
	})
	uploadRequest := httptest.NewRequest(http.MethodPut, "/object/upload/sign/"+bucket+"/signed.txt?token="+signed.Token, signedBody)
	uploadRequest.Header.Set("Content-Type", signedContentType)
	uploadResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(uploadResponse, uploadRequest)
	if uploadResponse.Code != http.StatusOK {
		t.Fatalf("signed multipart status=%d body=%q", uploadResponse.Code, uploadResponse.Body.String())
	}
	assertMultipartObject(t, service, claims, bucket, "signed.txt", "xyz", "application/x-signed", "max-age=120", "signed")
}

func TestCanonicalObjectGETAndHEADAllowAnonymousPublicBucketIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	fileStore, err := blob.NewFile(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	service := storage.New(db, fileStore, "canonical-public-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	publicBucket, privateBucket := "canonical-public-"+suffix, "canonical-private-"+suffix
	for _, bucket := range []storage.Bucket{
		{ID: publicBucket, Name: publicBucket, Public: true},
		{ID: privateBucket, Name: privateBucket},
	} {
		if err := service.CreateBucket(t.Context(), claims, bucket); err != nil {
			t.Fatal(err)
		}
		if _, err := service.UploadWithUserMetadata(t.Context(), claims, bucket.ID, "object.txt", strings.NewReader("public-contract"), 15, "text/plain", "no-cache", false, map[string]any{"custom": "value"}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=any($1::text[]); delete from storage.buckets where id=any($1::text[])`, []string{publicBucket, privateBucket})
			return err
		})
	})

	const secret = "canonical-public-jwt"
	token, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Config{JWTSecret: secret, JWTAlgorithm: "HS256"}, service)
	publicObject, err := service.GetObjectMetadata(t.Context(), claims, publicBucket, "object.txt", false)
	if err != nil {
		t.Fatal(err)
	}
	wantETag := responseETag(objectETag(publicObject))
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		request := httptest.NewRequest(method, "/object/"+publicBucket+"/object.txt", nil)
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("anonymous public %s status=%d body=%q", method, response.Code, response.Body.String())
		}
		if method == http.MethodGet && response.Body.String() != "public-contract" {
			t.Fatalf("anonymous public body=%q", response.Body.String())
		}
		if response.Header().Get("ETag") != wantETag || response.Header().Get("X-Robots-Tag") != "none" {
			t.Fatalf("public %s headers ETag=%q X-Robots-Tag=%q", method, response.Header().Get("ETag"), response.Header().Get("X-Robots-Tag"))
		}

		invalidRequest := httptest.NewRequest(method, "/object/"+publicBucket+"/object.txt", nil)
		invalidRequest.Header.Set("Authorization", "Bearer invalid")
		invalidResponse := httptest.NewRecorder()
		server.Handler().ServeHTTP(invalidResponse, invalidRequest)
		if invalidResponse.Code != http.StatusOK {
			t.Fatalf("invalid-JWT public %s status=%d body=%q", method, invalidResponse.Code, invalidResponse.Body.String())
		}
	}

	for _, authorization := range []string{"", "Bearer invalid"} {
		infoRequest := httptest.NewRequest(http.MethodGet, "/object/info/"+publicBucket+"/object.txt", nil)
		if authorization != "" {
			infoRequest.Header.Set("Authorization", authorization)
		}
		infoResponse := httptest.NewRecorder()
		server.Handler().ServeHTTP(infoResponse, infoRequest)
		if infoResponse.Code != http.StatusOK {
			t.Fatalf("public info auth=%q status=%d body=%q", authorization, infoResponse.Code, infoResponse.Body.String())
		}
		var info map[string]any
		if err := json.Unmarshal(infoResponse.Body.Bytes(), &info); err != nil {
			t.Fatal(err)
		}
		if len(info) != 14 {
			t.Fatalf("public info shape=%#v", info)
		}
		for key, want := range map[string]any{
			"id": publicObject.ID, "name": "object.txt", "version": publicObject.Version,
			"bucket_id": publicBucket, "size": float64(15), "content_type": "text/plain",
			"cache_control": "no-cache", "etag": wantETag, "archived_at": nil,
			"is_delete_marker": false, "is_versioned": false,
		} {
			if got := info[key]; got != want {
				t.Fatalf("public info %s=%#v, want %#v; shape=%#v", key, got, want, info)
			}
		}
		metadata, _ := info["metadata"].(map[string]any)
		if metadata["custom"] != "value" || infoResponse.Header().Get("ETag") != wantETag {
			t.Fatalf("public info metadata=%#v ETag=%q", metadata, infoResponse.Header().Get("ETag"))
		}
	}

	for _, conditionalETag := range []string{wantETag, strings.Trim(wantETag, `"`), "W/" + wantETag} {
		request := httptest.NewRequest(http.MethodGet, "/object/"+publicBucket+"/object.txt", nil)
		request.Header.Set("If-None-Match", conditionalETag)
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusNotModified {
			t.Fatalf("If-None-Match %q status=%d body=%q", conditionalETag, response.Code, response.Body.String())
		}
	}

	currentVersionInfo := httptest.NewRequest(http.MethodGet, "/object/info/"+publicBucket+"/object.txt?versionId="+publicObject.Version, nil)
	currentVersionResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(currentVersionResponse, currentVersionInfo)
	if currentVersionResponse.Code != http.StatusOK {
		t.Fatalf("current version info status=%d body=%q", currentVersionResponse.Code, currentVersionResponse.Body.String())
	}
	missingVersionInfo := httptest.NewRequest(http.MethodGet, "/object/info/"+publicBucket+"/object.txt?versionId="+uuid.NewString(), nil)
	missingVersionResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(missingVersionResponse, missingVersionInfo)
	if missingVersionResponse.Code != http.StatusBadRequest {
		t.Fatalf("missing version info status=%d body=%q", missingVersionResponse.Code, missingVersionResponse.Body.String())
	}

	privateAnonymous := httptest.NewRequest(http.MethodGet, "/object/"+privateBucket+"/object.txt", nil)
	privateAnonymousResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(privateAnonymousResponse, privateAnonymous)
	if privateAnonymousResponse.Code != http.StatusBadRequest {
		t.Fatalf("anonymous private status=%d body=%q", privateAnonymousResponse.Code, privateAnonymousResponse.Body.String())
	}
	privateInfo := httptest.NewRequest(http.MethodGet, "/object/info/"+privateBucket+"/object.txt", nil)
	privateInfoResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(privateInfoResponse, privateInfo)
	if privateInfoResponse.Code != http.StatusBadRequest {
		t.Fatalf("anonymous private info status=%d body=%q", privateInfoResponse.Code, privateInfoResponse.Body.String())
	}
	privateAuthorized := httptest.NewRequest(http.MethodGet, "/object/"+privateBucket+"/object.txt", nil)
	privateAuthorized.Header.Set("Authorization", "Bearer "+token)
	privateAuthorizedResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(privateAuthorizedResponse, privateAuthorized)
	if privateAuthorizedResponse.Code != http.StatusOK || privateAuthorizedResponse.Body.String() != "public-contract" {
		t.Fatalf("authorized private status=%d body=%q", privateAuthorizedResponse.Code, privateAuthorizedResponse.Body.String())
	}
}

func TestRESTObjectListHTTPPagesBeyondOneThousandIntegration(t *testing.T) {
	databaseURL := strings.TrimSpace(os.Getenv("GO_STORAGE_TEST_DATABASE_URL"))
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}
	bucket := "rest-list-http-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name) values($1,$1)`, bucket); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `
insert into storage.objects(bucket_id,name,version,metadata)
select $1,'target/' || lpad(value::text,4,'0'),gen_random_uuid()::text,'{"size":1}'::jsonb
from generate_series(0,1104) value`, bucket)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	const secret = "rest-list-http-secret"
	token, err := auth.MintRoleToken(secret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Config{JWTSecret: secret, JWTAlgorithm: "HS256"}, storage.New(db, nil, "rest-list-http-tenant"))
	request := httptest.NewRequest(http.MethodPost, "/object/list/"+bucket, strings.NewReader(`{"prefix":"target","limit":1500}`))
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	server.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("v1 list status=%d body=%q", response.Code, response.Body.String())
	}
	var v1 []storage.ObjectListItem
	if err := json.Unmarshal(response.Body.Bytes(), &v1); err != nil || len(v1) != 1105 {
		t.Fatalf("v1 list len=%d err=%v body-prefix=%q", len(v1), err, response.Body.String()[:min(response.Body.Len(), 200)])
	}
	if v1[1000].Name != "1000" || v1[1104].Name != "1104" {
		t.Fatalf("v1 list tail=%q/%q", v1[1000].Name, v1[1104].Name)
	}

	cursor := ""
	count := 0
	for page := 0; ; page++ {
		payload, _ := json.Marshal(map[string]any{"prefix": "target/", "limit": 97, "cursor": cursor})
		request := httptest.NewRequest(http.MethodPost, "/object/list-v2/"+bucket, bytes.NewReader(payload))
		request.Header.Set("Authorization", "Bearer "+token)
		response := httptest.NewRecorder()
		server.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("v2 page %d status=%d body=%q", page, response.Code, response.Body.String())
		}
		var result storage.ListObjectsV2Result
		if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		count += len(result.Objects)
		if !result.HasNext {
			break
		}
		if result.NextCursor == "" {
			t.Fatalf("v2 page %d hasNext without cursor", page)
		}
		cursor = result.NextCursor
		if page > 20 {
			t.Fatal("v2 cursor did not terminate")
		}
	}
	if count != 1105 {
		t.Fatalf("v2 list count=%d, want 1105", count)
	}

	badCursor := httptest.NewRequest(http.MethodPost, "/object/list-v2/"+bucket, strings.NewReader(`{"cursor":"not-base64","limit":10}`))
	badCursor.Header.Set("Authorization", "Bearer "+token)
	badCursorResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(badCursorResponse, badCursor)
	if badCursorResponse.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor status=%d body=%q", badCursorResponse.Code, badCursorResponse.Body.String())
	}
}

func multipartUploadBody(t *testing.T, payload string, fields map[string]string) (*bytes.Buffer, string) {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "object.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, payload); err != nil {
		t.Fatal(err)
	}
	// Deliberately serialize fields after the file. This catches parsers that
	// expose only fields encountered before streaming the first file part.
	for name, value := range fields {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return &body, writer.FormDataContentType()
}

func assertMultipartObject(t *testing.T, service *storage.Service, claims auth.Claims, bucket, name, wantBody, wantType, wantCache, wantKind string) {
	t.Helper()
	object, body, size, contentType, err := service.GetObject(t.Context(), claims, bucket, name, false)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	raw, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != wantBody || size != int64(len(wantBody)) || contentType != wantType {
		t.Fatalf("object bytes=%q size=%d type=%q", raw, size, contentType)
	}
	if object.Metadata["cacheControl"] != wantCache || object.UserMetadata["kind"] != wantKind {
		t.Fatalf("object metadata=%#v user_metadata=%#v", object.Metadata, object.UserMetadata)
	}
}
