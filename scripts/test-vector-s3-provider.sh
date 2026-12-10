#!/usr/bin/env bash
set -euo pipefail

if [[ "${GO_STORAGE_TEST_S3_VECTORS:-}" != "1" ]]; then
  echo "SKIP: set GO_STORAGE_TEST_S3_VECTORS=1 to authorize the destructive real AWS S3 Vectors gate" >&2
  exit 77
fi

if [[ -z "${GO_STORAGE_TEST_S3_VECTORS_BUCKET:-}" ]]; then
  echo "FAIL: GO_STORAGE_TEST_S3_VECTORS_BUCKET is required when the real AWS gate is enabled" >&2
  exit 2
fi

GOTOOLCHAIN="${GOTOOLCHAIN:-auto}" go test -count=1 -run '^TestAWSS3VectorsProviderIntegration$' ./internal/vector
