package server

import (
	"encoding/xml"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/zhangjunzhao/go-storage/internal/storage"
)

const defaultS3ListPartsLimit = 1000

// parseS3ListPartsParameters keeps HTTP validation separate from the storage
// keyset API, where maxParts=0 means "use the default". A supplied max-parts=0
// is invalid in native Storage's route schema.
func parseS3ListPartsParameters(query url.Values) (partNumberMarker, maxParts int, err error) {
	maxParts = defaultS3ListPartsLimit
	if _, supplied := query["part-number-marker"]; supplied {
		partNumberMarker, err = strconv.Atoi(query.Get("part-number-marker"))
		if err != nil || partNumberMarker < 0 || partNumberMarker > 10000 {
			return 0, 0, fmt.Errorf("argument part-number-marker must be an integer between 0 and 10000")
		}
	}
	if _, supplied := query["max-parts"]; supplied {
		maxParts, err = strconv.Atoi(query.Get("max-parts"))
		if err != nil || maxParts < 1 || maxParts > defaultS3ListPartsLimit {
			return 0, 0, fmt.Errorf("argument max-parts must be an integer between 1 and 1000")
		}
	}
	return partNumberMarker, maxParts, nil
}

// newS3ListPartsResult converts the database page to the AWS XML projection.
// Persisted ETags are unquoted internally and LastModified follows JavaScript
// Date.toISOString's millisecond precision used by native Storage.
func newS3ListPartsResult(bucket, key, uploadID string, partNumberMarker, maxParts int, page storage.MultipartPartPage) s3ListPartsResult {
	result := s3ListPartsResult{
		XMLNS:                "http://s3.amazonaws.com/doc/2006-03-01/",
		Bucket:               bucket,
		Key:                  key,
		UploadID:             uploadID,
		PartNumberMarker:     partNumberMarker,
		NextPartNumberMarker: page.NextPartNumberMarker,
		MaxParts:             maxParts,
		IsTruncated:          page.IsTruncated,
		Parts:                make([]s3ListPart, 0, len(page.Parts)),
	}
	for _, part := range page.Parts {
		etag := strings.TrimSpace(strings.Trim(part.ETag, `"`))
		result.Parts = append(result.Parts, s3ListPart{
			PartNumber:   part.Number,
			LastModified: part.CreatedAt.UTC().Truncate(time.Millisecond).Format("2006-01-02T15:04:05.000Z"),
			ETag:         `"` + etag + `"`,
			Size:         part.Size,
		})
	}
	return result
}

type s3ListPartsResult struct {
	XMLName              xml.Name     `xml:"ListPartsResult"`
	XMLNS                string       `xml:"xmlns,attr"`
	Bucket               string       `xml:"Bucket"`
	Key                  string       `xml:"Key"`
	UploadID             string       `xml:"UploadId"`
	PartNumberMarker     int          `xml:"PartNumberMarker"`
	NextPartNumberMarker int          `xml:"NextPartNumberMarker,omitempty"`
	MaxParts             int          `xml:"MaxParts"`
	IsTruncated          bool         `xml:"IsTruncated"`
	Parts                []s3ListPart `xml:"Part"`
}

type s3ListPart struct {
	PartNumber   int    `xml:"PartNumber"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}
