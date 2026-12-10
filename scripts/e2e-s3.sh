#!/usr/bin/env bash
set -euo pipefail

base_url="${GO_STORAGE_S3_URL:-http://127.0.0.1:15000/s3}"
bucket="s3-e2e-$(date +%s)-$RANDOM"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-supa-storage}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-secret1234}"
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"

aws_s3() { aws --endpoint-url "$base_url" s3api "$@"; }
cleanup() {
  aws_s3 delete-object --bucket "$bucket" --key nested/a.txt >/dev/null 2>&1 || true
  aws_s3 delete-bucket --bucket "$bucket" >/dev/null 2>&1 || true
}
trap cleanup EXIT

aws_s3 create-bucket --bucket "$bucket" >/dev/null
aws_s3 put-object --bucket "$bucket" --key nested/a.txt --body /etc/hostname --content-type text/plain >/dev/null
aws_s3 head-object --bucket "$bucket" --key nested/a.txt | grep -q '"ContentType": "text/plain"'
aws_s3 list-objects-v2 --bucket "$bucket" | grep -q 'nested/a.txt'
aws_s3 get-object --bucket "$bucket" --key nested/a.txt /dev/null >/dev/null
aws_s3 delete-object --bucket "$bucket" --key nested/a.txt >/dev/null
aws_s3 delete-bucket --bucket "$bucket" >/dev/null
echo "S3 SigV4 e2e passed: $bucket"
