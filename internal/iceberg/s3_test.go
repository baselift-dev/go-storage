package iceberg

import (
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/zhangjunzhao/go-storage/internal/config"
	"github.com/zhangjunzhao/go-storage/internal/database"
)

func TestIcebergS3LookupLocation(t *testing.T) {
	tests := []struct {
		name      string
		bucket    string
		key       string
		suffix    string
		mode      string
		want      string
		candidate bool
		wantErr   string
	}{
		{name: "ordinary bucket", bucket: "ordinary", key: "ns/table/data.parquet", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeBucket},
		{name: "bucket mode", bucket: "warehouse--table-s3", key: "anything", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeBucket, want: "s3://warehouse--table-s3", candidate: true},
		{name: "default config", bucket: "warehouse--table-s3", key: "anything", want: "s3://warehouse--table-s3", candidate: true},
		{name: "full path", bucket: "warehouse--table-s3", key: "namespace/table/data/0001.parquet", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath, want: "s3://warehouse--table-s3/namespace/table", candidate: true},
		{name: "suffix must be terminal", bucket: "warehouse--table-s3-copy", key: "namespace/table/data", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath},
		{name: "full path missing table falls back", bucket: "warehouse--table-s3", key: "namespace", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath},
		{name: "full path empty segment falls back", bucket: "warehouse--table-s3", key: "namespace//data", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath},
		{name: "full path traversal falls back", bucket: "warehouse--table-s3", key: "namespace/table/../other", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath},
		{name: "encoded bucket separator falls back", bucket: "warehouse%2fother--table-s3", key: "namespace/table/data", suffix: "--table-s3", mode: config.IcebergBucketDetectionModeFullPath},
		{name: "invalid mode", bucket: "warehouse--table-s3", key: "namespace/table/data", suffix: "--table-s3", mode: "PREFIX", wantErr: "unsupported Iceberg bucket detection mode"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, candidate, err := icebergS3LookupLocation(tt.bucket, tt.key, tt.suffix, tt.mode)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("icebergS3LookupLocation() error = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("icebergS3LookupLocation() error = %v", err)
			}
			if got != tt.want || candidate != tt.candidate {
				t.Fatalf("icebergS3LookupLocation() = (%q, %v), want (%q, %v)", got, candidate, tt.want, tt.candidate)
			}
		})
	}
}

func TestPhysicalBucketFromS3Location(t *testing.T) {
	tests := []struct {
		location string
		want     string
		wantErr  bool
	}{
		{location: "s3://warehouse--table-s3/namespace/table", want: "warehouse--table-s3"},
		{location: "https://warehouse--table-s3/namespace/table", wantErr: true},
		{location: "s3://user@warehouse--table-s3/namespace/table", wantErr: true},
		{location: "s3://warehouse--table-s3:9000/namespace/table", wantErr: true},
		{location: "s3://warehouse--table-s3/namespace/table?tenant=other", wantErr: true},
		{location: "s3:///namespace/table", wantErr: true},
		{location: "s3://warehouse%2fother--table-s3/namespace/table", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.location, func(t *testing.T) {
			got, err := physicalBucketFromS3Location(tt.location)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("physicalBucketFromS3Location() = %q, want error", got)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("physicalBucketFromS3Location() = (%q, %v), want (%q, nil)", got, err, tt.want)
			}
		})
	}
}

func TestResolveS3BucketScopesLookupToTenantIntegration(t *testing.T) {
	databaseURL := os.Getenv("GO_STORAGE_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Skip("GO_STORAGE_TEST_DATABASE_URL is not set")
	}
	db, err := database.Open(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Bootstrap(t.Context()); err != nil {
		t.Fatal(err)
	}

	suffix := strings.ToLower(strings.ReplaceAll(uuid.NewString(), "-", ""))[:12]
	tenantA, tenantB := "resolver-a-"+suffix, "resolver-b-"+suffix
	catalogID, namespaceID := uuid.NewString(), uuid.NewString()
	bucket := "warehouse-" + suffix + "--table-s3"
	location := "s3://" + bucket + "/namespace/table"
	if err := db.Super(t.Context(), func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `insert into public.iceberg_catalogs(id,tenant_id,name) values($1,$2,$3)`, catalogID, tenantA, "catalog-"+suffix); err != nil {
			return err
		}
		if _, err := tx.Exec(t.Context(), `insert into public.iceberg_namespaces(id,tenant_id,catalog_id,bucket_name,name) values($1,$2,$3,$4,$5)`, namespaceID, tenantA, catalogID, "catalog-"+suffix, "namespace"); err != nil {
			return err
		}
		_, err := tx.Exec(t.Context(), `insert into public.iceberg_tables(tenant_id,catalog_id,namespace_id,bucket_name,name,location) values($1,$2,$3,$4,$5,$6)`, tenantA, catalogID, namespaceID, "catalog-"+suffix, "table", location)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Super(t.Context(), func(tx pgx.Tx) error {
			_, _ = tx.Exec(t.Context(), `delete from public.iceberg_tables where catalog_id=$1`, catalogID)
			_, _ = tx.Exec(t.Context(), `delete from public.iceberg_namespaces where catalog_id=$1`, catalogID)
			_, err := tx.Exec(t.Context(), `delete from public.iceberg_catalogs where id=$1`, catalogID)
			return err
		})
	}()

	cfg := config.Config{
		IcebergBucketDetectionSuffix: "--table-s3",
		IcebergBucketDetectionMode:   config.IcebergBucketDetectionModeFullPath,
	}
	serviceA := &Service{db: db, cfg: cfg, tenantID: tenantA, multiTenant: true}
	physicalBucket, matched, err := serviceA.ResolveS3Bucket(t.Context(), bucket, "namespace/table/data.parquet")
	if err != nil || !matched || physicalBucket != bucket {
		t.Fatalf("tenant A resolution = (%q, %v, %v)", physicalBucket, matched, err)
	}

	serviceB := &Service{db: db, cfg: cfg, tenantID: tenantB, multiTenant: true}
	if physicalBucket, matched, err := serviceB.ResolveS3Bucket(t.Context(), bucket, "namespace/table/data.parquet"); err != nil || matched || physicalBucket != "" {
		t.Fatalf("tenant B resolution = (%q, %v, %v), want unmatched", physicalBucket, matched, err)
	}
	if physicalBucket, matched, err := serviceA.ResolveS3Bucket(t.Context(), bucket, "namespace/other/data.parquet"); err != nil || matched || physicalBucket != "" {
		t.Fatalf("wrong table resolution = (%q, %v, %v), want unmatched", physicalBucket, matched, err)
	}
}
