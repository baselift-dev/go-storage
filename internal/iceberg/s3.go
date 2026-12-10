package iceberg

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
)

// ResolveS3Bucket authorizes an S3 data-plane request against the Iceberg
// metastore and returns the physical bucket embedded in the registered table
// location. The tenant is deliberately taken from the Service rather than a
// caller argument so a request cannot resolve another tenant's table.
func (s *Service) ResolveS3Bucket(ctx context.Context, requestedBucket, requestedKey string) (string, bool, error) {
	if s == nil {
		return "", false, errors.New("Iceberg service is not initialized")
	}
	lookupLocation, candidate, err := icebergS3LookupLocation(
		requestedBucket,
		requestedKey,
		s.cfg.IcebergBucketDetectionSuffix,
		s.cfg.IcebergBucketDetectionMode,
	)
	if err != nil || !candidate {
		return "", false, err
	}
	if s.db == nil {
		return "", false, errors.New("Iceberg service is not initialized")
	}

	var tableLocation string
	err = s.db.Super(ctx, func(tx pgx.Tx) error {
		if s.multiTenant {
			return tx.QueryRow(ctx, `select location from public.iceberg_tables where tenant_id=$1 and location=$2 limit 1`, s.tenantID, lookupLocation).Scan(&tableLocation)
		}
		return tx.QueryRow(ctx, `select location from storage.iceberg_tables where location=$1 limit 1`, lookupLocation).Scan(&tableLocation)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("resolve Iceberg S3 table: %w", err)
	}

	physicalBucket, err := physicalBucketFromS3Location(tableLocation)
	if err != nil {
		return "", false, err
	}
	return physicalBucket, true, nil
}

func icebergS3LookupLocation(bucket, key, suffix, mode string) (string, bool, error) {
	if suffix == "" {
		suffix = config.DefaultIcebergBucketDetectionSuffix
	}
	if mode == "" {
		mode = config.IcebergBucketDetectionModeBucket
	}
	if !strings.HasSuffix(bucket, suffix) {
		return "", false, nil
	}
	if err := validateS3BucketComponent(bucket); err != nil {
		return "", false, nil
	}

	switch mode {
	case config.IcebergBucketDetectionModeBucket:
		return "s3://" + bucket, true, nil
	case config.IcebergBucketDetectionModeFullPath:
		segments := strings.Split(key, "/")
		if len(segments) < 2 {
			return "", false, nil
		}
		for _, segment := range segments {
			if segment == "" || segment == "." || segment == ".." || strings.ContainsAny(segment, "\\\x00") {
				return "", false, nil
			}
		}
		return "s3://" + bucket + "/" + segments[0] + "/" + segments[1], true, nil
	default:
		return "", false, fmt.Errorf("unsupported Iceberg bucket detection mode %q", mode)
	}
}

func physicalBucketFromS3Location(location string) (string, error) {
	parsed, err := url.Parse(location)
	if err != nil {
		return "", fmt.Errorf("invalid Iceberg table location: %w", err)
	}
	if parsed.Scheme != "s3" || parsed.Opaque != "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("invalid Iceberg table location %q", location)
	}
	if parsed.Port() != "" || parsed.Host == "" || parsed.Host != parsed.Hostname() {
		return "", fmt.Errorf("invalid Iceberg table location %q", location)
	}
	if err := validateS3BucketComponent(parsed.Host); err != nil {
		return "", fmt.Errorf("invalid Iceberg table location %q: %w", location, err)
	}
	return parsed.Host, nil
}

func validateS3BucketComponent(bucket string) error {
	if bucket == "" || bucket == "." || bucket == ".." {
		return errors.New("bucket name is empty or relative")
	}
	for _, character := range bucket {
		if character <= 0x20 || character >= 0x7f || strings.ContainsRune("/\\?#@:[]%", character) {
			return errors.New("bucket name contains an invalid character")
		}
	}
	return nil
}
