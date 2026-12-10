package server

import (
	"bytes"
	"context"
	"encoding/json"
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

func TestRESTAndS3HeadUseMetadataWithoutOpeningBlobIntegration(t *testing.T) {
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
	service := storage.New(db, fileStore, "head-metadata-tenant")
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	bucket := "head-metadata-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := service.CreateBucket(t.Context(), claims, storage.Bucket{ID: bucket, Name: bucket, Public: true}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_ = db.Super(ctx, func(tx pgx.Tx) error {
			_, cleanupErr := tx.Exec(ctx, `delete from storage.objects where bucket_id=$1; delete from storage.buckets where id=$1`, bucket)
			return cleanupErr
		})
	})
	object, err := service.Upload(t.Context(), claims, bucket, "head.txt", bytes.NewBufferString("metadata-only"), 13, "text/plain", "max-age=999", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := fileStore.Delete(t.Context(), service.Key(bucket, "head.txt", object.Version)); err != nil {
		t.Fatal(err)
	}

	const (
		jwtSecret = "head-metadata-jwt-secret"
		accessKey = "head-access"
		secretKey = "head-secret"
	)
	cfg := config.Config{
		JWTSecret: jwtSecret, JWTAlgorithm: "HS256", StorageS3Region: "us-east-1",
		S3ProtocolEnabled: true, S3ProtocolAccessKeyID: accessKey, S3ProtocolAccessKeySecret: secretKey,
	}
	server := New(cfg, service)

	restHead := httptest.NewRecorder()
	server.Handler().ServeHTTP(restHead, httptest.NewRequest(http.MethodHead, "/object/public/"+bucket+"/head.txt", nil))
	if restHead.Code != http.StatusOK || restHead.Header().Get("Content-Length") != "13" || restHead.Header().Get("Content-Type") != "text/plain" {
		t.Fatalf("REST HEAD status=%d headers=%v body=%q", restHead.Code, restHead.Header(), restHead.Body.String())
	}

	bearer, err := auth.MintRoleToken(jwtSecret, "service_role")
	if err != nil {
		t.Fatal(err)
	}
	mint := httptest.NewRequest(http.MethodPost, "/object/sign/"+bucket+"/head.txt", strings.NewReader(`{"expiresIn":600}`))
	mint.Header.Set("Authorization", "Bearer "+bearer)
	mintResponse := httptest.NewRecorder()
	server.Handler().ServeHTTP(mintResponse, mint)
	if mintResponse.Code != http.StatusOK {
		t.Fatalf("mint signed URL status=%d body=%q", mintResponse.Code, mintResponse.Body.String())
	}
	var signed struct {
		URL string `json:"signedURL"`
	}
	if err := json.NewDecoder(mintResponse.Body).Decode(&signed); err != nil {
		t.Fatal(err)
	}
	signedHead := httptest.NewRecorder()
	server.Handler().ServeHTTP(signedHead, httptest.NewRequest(http.MethodHead, signed.URL, nil))
	if signedHead.Code != http.StatusOK || signedHead.Header().Get("Expires") == "" || signedHead.Header().Get("Cache-Control") != "" {
		t.Fatalf("signed HEAD status=%d expires=%q cache-control=%q body=%q", signedHead.Code, signedHead.Header().Get("Expires"), signedHead.Header().Get("Cache-Control"), signedHead.Body.String())
	}

	s3Head := httptest.NewRecorder()
	server.handleS3(s3Head, signedS3HeaderRequest(t, http.MethodHead, "http://storage.example/s3/"+bucket+"/head.txt", accessKey, secretKey, ""))
	if s3Head.Code != http.StatusOK || s3Head.Header().Get("Content-Length") != "13" || s3Head.Header().Get("created-at") == "" {
		t.Fatalf("S3 HEAD status=%d headers=%v body=%q", s3Head.Code, s3Head.Header(), s3Head.Body.String())
	}

	// Imported native rows can have incomplete historical metadata. Native's
	// metadata-only HEAD omits unknown values; it does not manufacture a zero
	// length or use the internal object version as an ETag.
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		_, updateErr := tx.Exec(t.Context(), `update storage.objects set metadata=metadata-'size'-'eTag' where bucket_id=$1 and name='head.txt'`, bucket)
		return updateErr
	}); err != nil {
		t.Fatal(err)
	}
	missingMetadataREST := httptest.NewRecorder()
	server.Handler().ServeHTTP(missingMetadataREST, httptest.NewRequest(http.MethodHead, "/object/public/"+bucket+"/head.txt", nil))
	if missingMetadataREST.Code != http.StatusOK || missingMetadataREST.Header().Get("Content-Length") != "" || missingMetadataREST.Header().Get("ETag") != "" {
		t.Fatalf("REST incomplete-metadata HEAD status=%d headers=%v", missingMetadataREST.Code, missingMetadataREST.Header())
	}
	missingMetadataS3 := httptest.NewRecorder()
	server.handleS3(missingMetadataS3, signedS3HeaderRequest(t, http.MethodHead, "http://storage.example/s3/"+bucket+"/head.txt", accessKey, secretKey, ""))
	if missingMetadataS3.Code != http.StatusOK || missingMetadataS3.Header().Get("Content-Length") != "" || missingMetadataS3.Header().Get("ETag") != "" {
		t.Fatalf("S3 incomplete-metadata HEAD status=%d headers=%v", missingMetadataS3.Code, missingMetadataS3.Header())
	}

	staleHead := httptest.NewRecorder()
	server.handleS3(staleHead, signedS3HeaderRequest(t, http.MethodHead, "http://storage.example/s3/"+bucket+"/head.txt?versionId=stale", accessKey, secretKey, ""))
	if staleHead.Code != http.StatusNotFound || !strings.Contains(staleHead.Body.String(), "<Code>NoSuchKey</Code>") {
		t.Fatalf("S3 stale version HEAD status=%d body=%q", staleHead.Code, staleHead.Body.String())
	}

	bucketHead := httptest.NewRecorder()
	server.handleS3(bucketHead, signedS3HeaderRequest(t, http.MethodHead, "http://storage.example/s3/"+bucket, accessKey, secretKey, ""))
	if bucketHead.Code != http.StatusOK || bucketHead.Header().Get("x-amz-bucket-region") != "us-east-1" {
		t.Fatalf("S3 bucket HEAD status=%d region=%q", bucketHead.Code, bucketHead.Header().Get("x-amz-bucket-region"))
	}

	versioning := httptest.NewRecorder()
	server.handleS3(versioning, signedS3HeaderRequest(t, http.MethodGet, "http://storage.example/s3/"+bucket+"?versioning", accessKey, secretKey, ""))
	if versioning.Code != http.StatusOK || !strings.Contains(versioning.Body.String(), "<Status>Suspended</Status>") {
		t.Fatalf("S3 versioning status=%d body=%q", versioning.Code, versioning.Body.String())
	}

	missingLocation := httptest.NewRecorder()
	server.handleS3(missingLocation, signedS3HeaderRequest(t, http.MethodGet, "http://storage.example/s3/missing-"+bucket+"?location", accessKey, secretKey, ""))
	if missingLocation.Code == http.StatusOK || !strings.Contains(missingLocation.Body.String(), "<Code>NoSuchBucket</Code>") {
		t.Fatalf("missing S3 location status=%d body=%q", missingLocation.Code, missingLocation.Body.String())
	}
}
