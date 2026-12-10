#!/usr/bin/env bash
set -Eeuo pipefail
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
filter=$script_dir/minio-error-trace.jq
fixture=$(jq -cn '{type:"S3",api:"s3.PutObject",time:"2026-10-13T02:11:08Z",
  path:"/acceptance-objects/acceptance-01/sensitive-key?X-Amz-Credential=SECRET",
  request:{method:"PUT",body:"SECRET",headers:{Authorization:"SECRET",
    "X-Amz-Security-Token":"SECRET","X-Amz-Date":"20261013T021108Z"}},
  response:{statusCode:403,body:"<Error><Code>AccessDenied</Code><Message>SECRET</Message></Error>",
    headers:{"X-Amz-Request-Id":"REQUEST123",Server:"MinIO","Set-Cookie":"SECRET"}}}')
actual=$(printf '%s\n' "$fixture" | jq -c -f "$filter")
jq -e '(.event == "s3Forbidden" and .statusCode == 403 and .tenant == "acceptance-01" and
  .errorCode == "AccessDenied" and .requestID == "REQUEST123" and .server == "MinIO" and
  .requestDate == "20261013T021108Z" and .responseBodyBytes > 0) and
  .minioErrorCode == null and .payloadMode == null and
  .decodedContentLength == null and .wireContentLength == null and
  ((tostring | contains("SECRET")) | not) and
  ((tostring | contains("sensitive-key")) | not)' <<<"$actual" >/dev/null
printf '%s\n' "$fixture" | jq '.response.body="<html>SECRET</html>" |
  .response.headers={"x-amz-request-id":["lowercase-id"]} |
  .request.headers={"X-Amz-Date":"not a token SECRET"} | .path="other"' |
  jq -c -f "$filter" | jq -e '.errorCode == null and .requestID == "lowercase-id" and
    .tenant == null and .requestDate == null and ((tostring | contains("SECRET")) | not)' >/dev/null
[[ -z $(printf '%s\n' "$fixture" | jq '.response.statusCode=200' | jq -c -f "$filter") ]]
printf '%s\n' "$fixture" | jq '.request.headers["X-Amz-Date"]="SECRET_SHOULD_NOT_PERSIST"' |
  jq -c -f "$filter" | jq -e '.requestDate == null and
    ((tostring | contains("SECRET_SHOULD_NOT_PERSIST")) | not)' >/dev/null
# HTTP 403 can carry its useful code only in a MinIO response header, even
# when the XML body is missing or malformed. Header lookup is case-insensitive.
printf '%s\n' "$fixture" | jq '.response.body="SECRET" |
  .response.headers["X-MiNiO-ErRoR-CoDe"]=["SignatureDoesNotMatch"] |
  .response.headers["X-Minio-Error-Desc"]="SECRET" |
  .request.headers={"x-amz-date":["20261013T021108Z"],
    "x-AMZ-content-sha256":"STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
    "x-amz-decoded-content-length":["65536"],"CONTENT-LENGTH":"65712",
    Authorization:"SECRET","x-amz-security-token":"SECRET"}' |
  jq -c -f "$filter" | jq -e '.errorCode == null and
    .minioErrorCode == "SignatureDoesNotMatch" and .requestDate == "20261013T021108Z" and
    .payloadMode == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" and
    .decodedContentLength == 65536 and .wireContentLength == 65712 and
    ((tostring | contains("SECRET")) | not)' >/dev/null
for mode in STREAMING-AWS4-HMAC-SHA256-PAYLOAD STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER STREAMING-UNSIGNED-PAYLOAD-TRAILER UNSIGNED-PAYLOAD; do
  printf '%s\n' "$fixture" | jq --arg mode "$mode" '.request.headers["X-Amz-Content-Sha256"]=$mode' |
    jq -c -f "$filter" | jq -e --arg mode "$mode" '.payloadMode == $mode' >/dev/null
done
# Ordinary SHA256 values are classified, never persisted verbatim.
printf '%s\n' "$fixture" | jq '.request.headers["X-Amz-Content-Sha256"]=("a" * 64)' |
  jq -c -f "$filter" | jq -e '.payloadMode == "SHA256" and
    ((tostring | contains("a" * 64)) | not)' >/dev/null
for invalid in '"SECRET with spaces"' '"SECRET/path"' '"SECRET:token"' '"SECRET\n"' '""' '("A" * 65)' 'false' '{}' '[]'; do
  printf '%s\n' "$fixture" | jq ".response.headers[\"X-Minio-Error-Code\"]=$invalid |
    .request.headers[\"X-Amz-Content-Sha256\"]=$invalid" |
    jq -c -f "$filter" | jq -e '.minioErrorCode == null and .payloadMode == null and
      ((tostring | contains("SECRET")) | not)' >/dev/null
done
for invalid in '"-1"' '-1' '"1.5"' '1.5' '"1e3"' '"+1"' '"01"' '" 1"' '"1\n"' '"9007199254740992"' '9007199254740992' '"999999999999999999999999"' '"SECRET"' 'null' 'false' '{}'; do
  printf '%s\n' "$fixture" | jq ".request.headers[\"Content-Length\"]=$invalid |
    .request.headers[\"X-Amz-Decoded-Content-Length\"]=$invalid" |
    jq -c -f "$filter" | jq -e '.decodedContentLength == null and .wireContentLength == null and
      ((tostring | contains("SECRET")) | not)' >/dev/null
done
printf '%s\n' "$fixture" | jq '.request.headers={"x-amz-date":"20261013T021108Z\n"} |
  .response.headers["Server"]="SECRET\n"' |
  jq -c -f "$filter" | jq -e '.requestDate == null and .server == null and
    ((tostring | contains("SECRET")) | not)' >/dev/null
for valid in '"0"' '0' '"9007199254740991"' '9007199254740991'; do
  printf '%s\n' "$fixture" | jq ".request.headers[\"Content-Length\"]=$valid |
    .request.headers[\"X-Amz-Decoded-Content-Length\"]=$valid" |
    jq -c -f "$filter" | jq -e --argjson expected "$valid" \
      '.decodedContentLength == ($expected|tonumber) and .wireContentLength == ($expected|tonumber)' >/dev/null
done
jq -cn '{status:"error",error:{message:"SECRET"}}' | jq -c -f "$filter" |
  jq -e '.event == "traceClientError" and ((tostring | contains("SECRET")) | not)' >/dev/null
bash -n "$script_dir/observe-minio-errors.sh"
fixture_run=$(mktemp -d)
trap 'rmdir -- "$fixture_run"' EXIT
blocked_code=0
blocked_message=$(bash "$script_dir/observe-minio-errors.sh" "$fixture_run" "$fixture_run/diagnostics" 2>&1) || blocked_code=$?
[[ $blocked_code == 2 && $blocked_message == 'Diagnostics must be outside the active run directory' ]]
[[ ! -e "$fixture_run/diagnostics" ]]
echo 'PASS: MinIO forbidden trace redaction and malformed-body regressions'
