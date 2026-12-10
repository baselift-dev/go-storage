package server

import (
	"encoding/xml"
	"net/url"
	"testing"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

func TestParseS3ListPartsParameters(t *testing.T) {
	tests := []struct {
		name       string
		query      url.Values
		wantMarker int
		wantLimit  int
		wantError  bool
	}{
		{name: "defaults", query: url.Values{}, wantLimit: 1000},
		{name: "explicit", query: url.Values{"part-number-marker": {"7"}, "max-parts": {"23"}}, wantMarker: 7, wantLimit: 23},
		{name: "maximums", query: url.Values{"part-number-marker": {"10000"}, "max-parts": {"1000"}}, wantMarker: 10000, wantLimit: 1000},
		{name: "empty marker", query: url.Values{"part-number-marker": {""}}, wantError: true},
		{name: "negative marker", query: url.Values{"part-number-marker": {"-1"}}, wantError: true},
		{name: "marker too large", query: url.Values{"part-number-marker": {"10001"}}, wantError: true},
		{name: "empty limit", query: url.Values{"max-parts": {""}}, wantError: true},
		{name: "zero limit", query: url.Values{"max-parts": {"0"}}, wantError: true},
		{name: "limit too large", query: url.Values{"max-parts": {"1001"}}, wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			marker, limit, err := parseS3ListPartsParameters(test.query)
			if test.wantError {
				if err == nil {
					t.Fatalf("parseS3ListPartsParameters(%v) succeeded", test.query)
				}
				return
			}
			if err != nil || marker != test.wantMarker || limit != test.wantLimit {
				t.Fatalf("parseS3ListPartsParameters(%v) = (%d,%d,%v), want (%d,%d,nil)", test.query, marker, limit, err, test.wantMarker, test.wantLimit)
			}
		})
	}
}

func TestS3ListPartsResultXMLMatchesAWSShape(t *testing.T) {
	modified := time.Date(2026, time.September, 6, 7, 8, 9, 123987654, time.FixedZone("offset", 2*60*60))
	result := newS3ListPartsResult("bucket&name", "folder/<key>", "upload&id", 4, 1, storage.MultipartPartPage{
		Parts:                []storage.MultipartPart{{Number: 5, ETag: `"etag&value"`, Size: 123, CreatedAt: modified}},
		IsTruncated:          true,
		NextPartNumberMarker: 5,
	})
	encoded, err := xml.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	const expected = `<ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bucket&amp;name</Bucket><Key>folder/&lt;key&gt;</Key><UploadId>upload&amp;id</UploadId><PartNumberMarker>4</PartNumberMarker><NextPartNumberMarker>5</NextPartNumberMarker><MaxParts>1</MaxParts><IsTruncated>true</IsTruncated><Part><PartNumber>5</PartNumber><LastModified>2026-09-06T05:08:09.123Z</LastModified><ETag>&#34;etag&amp;value&#34;</ETag><Size>123</Size></Part></ListPartsResult>`
	if string(encoded) != expected {
		t.Fatalf("ListParts XML = %s, want %s", encoded, expected)
	}
}

func TestS3ListPartsResultOmitsNextMarkerWhenComplete(t *testing.T) {
	encoded, err := xml.Marshal(newS3ListPartsResult("bucket", "key", "upload", 0, 1000, storage.MultipartPartPage{}))
	if err != nil {
		t.Fatal(err)
	}
	const expected = `<ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload</UploadId><PartNumberMarker>0</PartNumberMarker><MaxParts>1000</MaxParts><IsTruncated>false</IsTruncated></ListPartsResult>`
	if string(encoded) != expected {
		t.Fatalf("complete ListParts XML = %s, want %s", encoded, expected)
	}
}
