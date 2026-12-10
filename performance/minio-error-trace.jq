# Supplemental diagnostics only. Never serialize raw headers, request/response
# bodies, query strings, credentials, or arbitrary mc error messages.
def token:
  if type == "string" and test("\\A[A-Za-z0-9_./:-]{1,128}\\z") then . else null end;
def header_from($headers; $name):
  ($headers // {} | to_entries |
    map(select((.key | ascii_downcase) == $name)) | first | .value) |
  if type == "array" then first else . end;
def header($name): header_from(.response.headers; $name);
def request_header($name): header_from(.request.headers; $name);
def error_code:
  if type == "string" and test("\\A[A-Za-z][A-Za-z0-9_]{0,63}\\z") then . else null end;
def payload_mode:
  if . == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" or
     . == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" or
     . == "STREAMING-UNSIGNED-PAYLOAD-TRAILER" or . == "UNSIGNED-PAYLOAD" then .
  elif type == "string" and test("\\A[A-Fa-f0-9]{64}\\z") then "SHA256"
  else null end;
def safe_length:
  (if type == "number" then .
   elif type == "string" and test("\\A(0|[1-9][0-9]{0,15})\\z") then tonumber
   else null end) |
  if type == "number" and . >= 0 and . <= 9007199254740991 and floor == . then . else null end;
if .type == "S3" and .response.statusCode == 403 then
  (.response.body // "" | if type == "string" then . else "" end) as $body |
  (.path // "" | if type == "string" then split("?")[0] else "" end) as $path |
  {
    schemaVersion: 1,
    event: "s3Forbidden",
    observedAt: (now | todateiso8601),
    serverTime: (.time | token),
    api: (.api | token),
    method: (.request.method | token),
    tenant: ((try ($path | capture("^/acceptance-objects/(?<id>acceptance-[0-9]{2})/").id) catch null) // null),
    statusCode: 403,
    requestID: (header("x-amz-request-id") | token),
    server: (header("server") | token),
    errorCode: ((try ($body | capture("<Code>(?<code>[A-Za-z0-9_]{1,64})</Code>").code) catch null) // null),
    minioErrorCode: (header("x-minio-error-code") | error_code),
    responseBodyBytes: ($body | utf8bytelength),
    requestDate: (request_header("x-amz-date") |
      if type == "string" and test("\\A[0-9]{8}T[0-9]{6}Z\\z") then . else null end),
    payloadMode: (request_header("x-amz-content-sha256") | payload_mode),
    decodedContentLength: (request_header("x-amz-decoded-content-length") | safe_length),
    wireContentLength: (request_header("content-length") | safe_length)
  }
elif .status == "error" then
  {schemaVersion:1,event:"traceClientError",observedAt:(now | todateiso8601)}
else empty end
