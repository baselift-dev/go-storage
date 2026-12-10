package server

import (
	"context"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/auth"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestS3ListMultipartUploadsResponseAndContinuationIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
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
	runID := strings.ReplaceAll(uuid.NewString(), "-", "")
	bucket := "s3multipartlist" + runID
	prefixUploadID := runID + "-prefix"
	plainUploadID := runID + "-plain"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into storage.buckets(id,name,public) values($1,$1,false)`, bucket); err != nil {
			return err
		}
		for index, item := range []struct{ id, key string }{
			{prefixUploadID, "folder/a space/part"},
			{plainUploadID, "folder/z"},
		} {
			if _, err := tx.Exec(t.Context(), `
				insert into storage.s3_multipart_uploads
				(id,in_progress_size,upload_signature,bucket_id,key,version,owner_id,created_at)
				values($1,0,'',$2,$3,$4,'', $5)`, item.id, bucket, item.key, uuid.NewString(), time.Date(2026, 9, 6, 13, 0, index, 0, time.UTC)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Super(context.Background(), func(tx pgx.Tx) error {
			if _, err := tx.Exec(context.Background(), `delete from storage.s3_multipart_uploads where bucket_id=$1`, bucket); err != nil {
				return err
			}
			_, err := tx.Exec(context.Background(), `delete from storage.buckets where id=$1`, bucket)
			return err
		})
	})

	server := New(config.Config{}, storage.New(db, nil, "s3-multipart-list-tenant"))
	claims := auth.Claims{Role: "service_role", Raw: map[string]any{"role": "service_role"}}
	firstQuery := url.Values{
		"uploads":       {""},
		"prefix":        {"folder/"},
		"delimiter":     {"/"},
		"max-uploads":   {"1"},
		"encoding-type": {"url"},
	}
	first := httptest.NewRecorder()
	server.handleS3Bucket(first, httptest.NewRequest(http.MethodGet, "/s3/"+bucket+"?"+firstQuery.Encode(), nil), claims, bucket)
	if first.Code != http.StatusOK {
		t.Fatalf("first page status=%d body=%s", first.Code, first.Body.String())
	}
	var firstPage s3MultipartListXML
	if err := xml.Unmarshal(first.Body.Bytes(), &firstPage); err != nil {
		t.Fatal(err)
	}
	if firstPage.Bucket != bucket || firstPage.Prefix != "folder%2F" || firstPage.Delimiter != "%2F" || firstPage.EncodingType != "url" || firstPage.MaxUploads != 1 || !firstPage.IsTruncated {
		t.Fatalf("first page metadata = %+v", firstPage)
	}
	if firstPage.NextKeyMarker != "folder%2Fa%20space%2F" || firstPage.NextUploadIDMarker != prefixUploadID || len(firstPage.Uploads) != 0 || len(firstPage.CommonPrefixes) != 1 || firstPage.CommonPrefixes[0].Prefix != "folder%2Fa%20space%2F" {
		t.Fatalf("first page entries = %+v", firstPage)
	}

	secondQuery := url.Values{
		"uploads":          {""},
		"prefix":           {"folder/"},
		"delimiter":        {"/"},
		"max-uploads":      {"1"},
		"key-marker":       {"folder/a space/"},
		"upload-id-marker": {firstPage.NextUploadIDMarker},
	}
	second := httptest.NewRecorder()
	server.handleS3Bucket(second, httptest.NewRequest(http.MethodGet, "/s3/"+bucket+"?"+secondQuery.Encode(), nil), claims, bucket)
	if second.Code != http.StatusOK {
		t.Fatalf("second page status=%d body=%s", second.Code, second.Body.String())
	}
	var secondPage s3MultipartListXML
	if err := xml.Unmarshal(second.Body.Bytes(), &secondPage); err != nil {
		t.Fatal(err)
	}
	if secondPage.IsTruncated || len(secondPage.CommonPrefixes) != 0 || len(secondPage.Uploads) != 1 || secondPage.Uploads[0].Key != "folder/z" || secondPage.Uploads[0].UploadID != plainUploadID || secondPage.Uploads[0].StorageClass != "STANDARD" {
		t.Fatalf("second page = %+v", secondPage)
	}
}

type s3MultipartListXML struct {
	XMLName            xml.Name `xml:"ListMultipartUploadsResult"`
	Bucket             string   `xml:"Bucket"`
	KeyMarker          string   `xml:"KeyMarker"`
	UploadIDMarker     string   `xml:"UploadIdMarker"`
	NextKeyMarker      string   `xml:"NextKeyMarker"`
	NextUploadIDMarker string   `xml:"NextUploadIdMarker"`
	Delimiter          string   `xml:"Delimiter"`
	Prefix             string   `xml:"Prefix"`
	EncodingType       string   `xml:"EncodingType"`
	MaxUploads         int      `xml:"MaxUploads"`
	IsTruncated        bool     `xml:"IsTruncated"`
	Uploads            []struct {
		Key          string `xml:"Key"`
		UploadID     string `xml:"UploadId"`
		StorageClass string `xml:"StorageClass"`
		Initiated    string `xml:"Initiated"`
	} `xml:"Upload"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
}
