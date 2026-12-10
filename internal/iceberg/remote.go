package iceberg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	appconfig "github.com/zhangjunzhao/go-storage/internal/config"
)

const (
	// Table metadata can legitimately exceed the previous 8 MiB cap. Decode
	// through a bounded stream so large snapshots do not require an additional
	// full response copy while retaining a hard memory/abuse ceiling.
	remoteResponseLimit = int64(64 << 20)
	remoteErrorLimit    = int64(64 << 10)
	remoteMessageLimit  = 1024
)

// ErrRemoteCatalog marks failures produced while contacting or decoding the
// external catalog. Unlike an Iceberg error response returned by that catalog,
// these are local gateway failures and must never fall through to HTTP 400.
var ErrRemoteCatalog = errors.New("remote Iceberg catalog failure")

// RemoteClient is the protocol-focused part of the Iceberg REST integration.
// Storage owns tenant/catalog metadata and maps it to a remote warehouse and
// namespace.
type RemoteClient struct {
	base               *url.URL
	cfg                appconfig.Config
	pathMode           string
	client             *http.Client
	credentialProvider aws.CredentialsProvider
	signer             v4.HTTPSigner
	now                func() time.Time
	responseLimit      int64
}

func newRemote(cfg appconfig.Config) (*RemoteClient, error) {
	if cfg.IcebergCatalogURL == "" {
		return nil, nil
	}

	u, err := url.Parse(cfg.IcebergCatalogURL)
	if err != nil || u.Scheme == "" || u.Host == "" || u.Opaque != "" {
		return nil, fmt.Errorf("invalid ICEBERG_CATALOG_URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("ICEBERG_CATALOG_URL must use http or https")
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("ICEBERG_CATALOG_URL must not contain user info, a query, or a fragment")
	}

	pathMode := cfg.IcebergCatalogPathMode
	if pathMode == "" {
		pathMode = appconfig.IcebergCatalogPathModeWarehouse
	}
	if pathMode != appconfig.IcebergCatalogPathModeWarehouse && pathMode != appconfig.IcebergCatalogPathModeStandard && pathMode != appconfig.IcebergCatalogPathModeGlue {
		return nil, fmt.Errorf("ICEBERG_CATALOG_PATH_MODE must be warehouse, standard, or glue")
	}
	signingService := strings.ToLower(strings.TrimSpace(cfg.IcebergCatalogSigV4Service))
	if signingService == "" {
		signingService = appconfig.DefaultIcebergCatalogSigV4Service
	}
	if !validSigV4Service(signingService) {
		return nil, fmt.Errorf("ICEBERG_CATALOG_SIGV4_SERVICE must be a valid AWS signing service")
	}

	client := &RemoteClient{
		base:     u,
		cfg:      cfg,
		pathMode: pathMode,
		client: &http.Client{
			Timeout: time.Minute,
			// Redirects change the signed target and may replay a mutation. Surface
			// them as remote responses rather than following them automatically.
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		signer:        v4.NewSigner(),
		now:           time.Now,
		responseLimit: remoteResponseLimit,
	}

	switch cfg.IcebergCatalogAuthType {
	case "token":
		if strings.TrimSpace(cfg.IcebergCatalogToken) == "" {
			return nil, fmt.Errorf("ICEBERG_CATALOG_AUTH_TOKEN is required when ICEBERG_CATALOG_AUTH_TYPE=token")
		}
		if containsHeaderControl(cfg.IcebergCatalogToken) {
			return nil, fmt.Errorf("ICEBERG_CATALOG_AUTH_TOKEN contains invalid characters")
		}
	case "sigv4":
		if strings.TrimSpace(cfg.StorageS3Region) == "" || strings.ContainsAny(cfg.StorageS3Region, "/\r\n") {
			return nil, fmt.Errorf("STORAGE_S3_REGION is required for Iceberg SigV4 authentication")
		}
		provider, err := icebergCredentialProvider(cfg)
		if err != nil {
			return nil, err
		}
		client.credentialProvider = provider
	default:
		return nil, fmt.Errorf("ICEBERG_CATALOG_AUTH_TYPE must be sigv4 or token")
	}

	client.cfg.IcebergCatalogPathMode = pathMode
	client.cfg.IcebergCatalogSigV4Service = signingService
	return client, nil
}

func validSigV4Service(value string) bool {
	if len(value) == 0 || len(value) > 63 {
		return false
	}
	for index, character := range value {
		if character >= 'a' && character <= 'z' || character >= '0' && character <= '9' || character == '-' && index > 0 {
			continue
		}
		return false
	}
	return true
}

func icebergCredentialProvider(cfg appconfig.Config) (aws.CredentialsProvider, error) {
	hasAccessKey := strings.TrimSpace(cfg.AWSAccessKeyID) != ""
	hasSecretKey := strings.TrimSpace(cfg.AWSSecretAccessKey) != ""
	if hasAccessKey != hasSecretKey {
		return nil, fmt.Errorf("AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be configured together for Iceberg SigV4 authentication")
	}
	if containsHeaderControl(cfg.AWSAccessKeyID) || containsHeaderControl(cfg.AWSSessionToken) {
		return nil, fmt.Errorf("AWS credentials contain invalid characters")
	}
	if hasAccessKey {
		return aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			cfg.AWSAccessKeyID,
			cfg.AWSSecretAccessKey,
			cfg.AWSSessionToken,
		)), nil
	}
	if cfg.AWSSessionToken != "" {
		return nil, fmt.Errorf("AWS_SESSION_TOKEN requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}

	// Match the native client's default credential behavior: environment,
	// shared config/credentials, SSO, web identity (IRSA), ECS, then IMDS.
	sdkConfig, err := awsconfig.LoadDefaultConfig(context.Background(), awsconfig.WithRegion(cfg.StorageS3Region))
	if err != nil {
		return nil, fmt.Errorf("load AWS credentials for Iceberg SigV4 authentication: %w", err)
	}
	return sdkConfig.Credentials, nil
}

func containsHeaderControl(value string) bool {
	return strings.ContainsAny(value, "\r\n")
}

type remoteError struct {
	Status  int
	Type    string
	Message string
}

func (e *remoteError) Error() string {
	detail := e.Message
	if detail == "" {
		detail = http.StatusText(e.Status)
	}
	if detail == "" {
		detail = "remote error"
	}
	if e.Type != "" {
		return fmt.Sprintf("remote Iceberg catalog returned %d (%s): %s", e.Status, e.Type, detail)
	}
	return fmt.Sprintf("remote Iceberg catalog returned %d: %s", e.Status, detail)
}

func remoteStatus(err error) int {
	var remote *remoteError
	if errors.As(err, &remote) {
		return remote.Status
	}
	return 0
}

// RemoteErrorDetails exposes a sanitized external Catalog error to the HTTP
// facade without exporting the transport error implementation itself.
func RemoteErrorDetails(err error) (status int, kind, message string, ok bool) {
	var remote *remoteError
	if !errors.As(err, &remote) {
		return 0, "", "", false
	}
	return remote.Status, remote.Type, remote.Message, true
}

func (c *RemoteClient) call(ctx context.Context, method string, segments []string, query url.Values, body any, out *map[string]any) error {
	u, err := c.endpoint(segments, query)
	if err != nil {
		return err
	}

	var payload []byte
	if body != nil {
		payload, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode remote Iceberg catalog request: %w", err)
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create remote Iceberg catalog request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if err := c.authorize(ctx, req, payload); err != nil {
		return fmt.Errorf("%w: authorize request: %w", ErrRemoteCatalog, err)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("%w: request failed: %w", ErrRemoteCatalog, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		data, err := readLimitedResponse(resp.Body, remoteErrorLimit)
		if err != nil {
			// The upstream status is authoritative even when its untrusted error
			// payload is oversized, truncated, or unreadable. Discard that payload
			// and retain only the sanitized status so 503 still maps to SlowDown
			// instead of being misclassified as a local gateway failure.
			return &remoteError{Status: resp.StatusCode}
		}
		return parseRemoteError(resp.StatusCode, resp.Header.Get("Content-Type"), data)
	}
	limit := c.responseLimit
	if limit <= 0 {
		limit = remoteResponseLimit
	}
	if err := decodeRemoteSuccessReader(resp.Header.Get("Content-Type"), resp.Body, out, limit); err != nil {
		return fmt.Errorf("%w: read success response: %w", ErrRemoteCatalog, err)
	}
	return nil
}

func (c *RemoteClient) endpoint(segments []string, query url.Values) (*url.URL, error) {
	u := *c.base
	escapedPath := strings.TrimRight(c.base.EscapedPath(), "/")
	for _, segment := range segments {
		escapedPath += "/" + awsURIEncode(segment, true)
	}
	if escapedPath == "" {
		escapedPath = "/"
	}
	decodedPath, err := url.PathUnescape(escapedPath)
	if err != nil {
		return nil, fmt.Errorf("invalid Iceberg catalog path")
	}
	u.Path = decodedPath
	u.RawPath = escapedPath
	u.RawQuery = canonicalQuery(query)
	u.ForceQuery = false
	return &u, nil
}

func readLimitedResponse(reader io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response body exceeds %d bytes", limit)
	}
	return data, nil
}

func decodeRemoteSuccessReader(contentType string, reader io.Reader, out *map[string]any, limit int64) error {
	if contentType != "" && !isJSONContentType(contentType) {
		return fmt.Errorf("remote Iceberg catalog returned a non-JSON response")
	}
	limited := &io.LimitedReader{R: reader, N: limit + 1}
	decoder := json.NewDecoder(limited)
	decoder.UseNumber()
	var decoded any
	if err := decoder.Decode(&decoded); err != nil {
		if errors.Is(err, io.EOF) {
			if out != nil {
				return fmt.Errorf("remote Iceberg catalog returned an empty response body")
			}
			return nil
		}
		if limited.N == 0 {
			return fmt.Errorf("response body exceeds %d bytes", limit)
		}
		return fmt.Errorf("decode remote Iceberg catalog response: %w", err)
	}
	if err := requireJSONEOF(decoder); err != nil {
		if limited.N == 0 {
			return fmt.Errorf("response body exceeds %d bytes", limit)
		}
		return fmt.Errorf("decode remote Iceberg catalog response: %w", err)
	}
	if limited.N == 0 {
		return fmt.Errorf("response body exceeds %d bytes", limit)
	}
	if out != nil {
		object, ok := decoded.(map[string]any)
		if !ok || object == nil {
			return fmt.Errorf("remote Iceberg catalog returned a non-object JSON response")
		}
		*out = object
	}
	return nil
}

func requireJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

func isJSONContentType(value string) bool {
	mediaType, _, err := mime.ParseMediaType(value)
	if err != nil {
		return false
	}
	mediaType = strings.ToLower(mediaType)
	return mediaType == "application/json" || strings.HasPrefix(mediaType, "application/") && strings.HasSuffix(mediaType, "+json")
}

func parseRemoteError(status int, contentType string, data []byte) error {
	result := &remoteError{Status: status}
	if contentType == "" || !isJSONContentType(contentType) || len(bytes.TrimSpace(data)) == 0 {
		return result
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var payload map[string]any
	if err := decoder.Decode(&payload); err != nil || requireJSONEOF(decoder) != nil {
		return result
	}
	envelope, ok := payload["error"].(map[string]any)
	if !ok {
		return result
	}
	message, messageOK := envelope["message"].(string)
	errorType, typeOK := envelope["type"].(string)
	if !messageOK || !typeOK || !validRemoteErrorCode(envelope["code"]) {
		return result
	}
	result.Message = sanitizeRemoteText(message)
	result.Type = sanitizeRemoteText(errorType)
	return result
}

func validRemoteErrorCode(code any) bool {
	switch code := code.(type) {
	case json.Number:
		_, err := strconv.Atoi(code.String())
		return err == nil
	case string:
		_, err := strconv.Atoi(code)
		return err == nil
	default:
		return false
	}
}

func sanitizeRemoteText(value string) string {
	value = strings.Join(strings.Fields(strings.ToValidUTF8(value, "�")), " ")
	runes := []rune(value)
	if len(runes) > remoteMessageLimit {
		value = string(runes[:remoteMessageLimit]) + "…"
	}
	return value
}

// warehouseCall uses the native Storage/S3 Tables/Polaris warehouse-prefixed
// route by default. Glue's REST endpoint requires a two-segment
// /catalogs/{catalog} prefix, while the Apache fixture uses the unprefixed
// standard layout. Requests are never retried using a guessed path based on
// response text.
func (c *RemoteClient) warehouseCall(ctx context.Context, method, warehouse string, segments []string, query url.Values, body any, out *map[string]any) error {
	if c.pathMode == appconfig.IcebergCatalogPathModeWarehouse || c.pathMode == appconfig.IcebergCatalogPathModeGlue {
		if warehouse == "" {
			return fmt.Errorf("Iceberg warehouse is required")
		}
		prefix := []string{warehouse}
		if c.pathMode == appconfig.IcebergCatalogPathModeGlue {
			prefix = []string{"catalogs", warehouse}
		}
		segments = append(prefix, segments...)
	}
	return c.call(ctx, method, segments, query, body, out)
}

func (c *RemoteClient) authorize(ctx context.Context, req *http.Request, payload []byte) error {
	switch c.cfg.IcebergCatalogAuthType {
	case "token":
		req.Header.Set("Authorization", "Bearer "+c.cfg.IcebergCatalogToken)
		return nil
	case "sigv4":
		credentials, err := c.credentialProvider.Retrieve(ctx)
		if err != nil {
			return fmt.Errorf("retrieve AWS credentials for Iceberg SigV4 authentication: %w", err)
		}
		if credentials.AccessKeyID == "" || credentials.SecretAccessKey == "" || containsHeaderControl(credentials.AccessKeyID) || containsHeaderControl(credentials.SessionToken) {
			return fmt.Errorf("AWS credential provider returned invalid credentials for Iceberg SigV4 authentication")
		}
		if err := signV4(ctx, c.signer, credentials, req, payload, c.cfg.IcebergCatalogSigV4Service, c.cfg.StorageS3Region, c.now().UTC()); err != nil {
			return fmt.Errorf("sign remote Iceberg catalog request: %w", err)
		}
		return nil
	default:
		return fmt.Errorf("unsupported Iceberg catalog authentication mode")
	}
}

func signV4(ctx context.Context, signer v4.HTTPSigner, credentials aws.Credentials, req *http.Request, payload []byte, service, region string, signingTime time.Time) error {
	return signer.SignHTTP(ctx, credentials, req, sha256Hex(payload), service, region, signingTime)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func canonicalQuery(values url.Values) string {
	type pair struct {
		name  string
		value string
	}
	pairs := make([]pair, 0)
	for name, values := range values {
		encodedName := awsURIEncode(name, true)
		if len(values) == 0 {
			pairs = append(pairs, pair{name: encodedName})
			continue
		}
		for _, value := range values {
			pairs = append(pairs, pair{name: encodedName, value: awsURIEncode(value, true)})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].name == pairs[j].name {
			return pairs[i].value < pairs[j].value
		}
		return pairs[i].name < pairs[j].name
	})
	encoded := make([]string, len(pairs))
	for i, pair := range pairs {
		encoded[i] = pair.name + "=" + pair.value
	}
	return strings.Join(encoded, "&")
}

func awsURIEncode(value string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var encoded strings.Builder
	encoded.Grow(len(value))
	for i := 0; i < len(value); i++ {
		char := value[i]
		if char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9' || char == '-' || char == '.' || char == '_' || char == '~' || char == '/' && !encodeSlash {
			encoded.WriteByte(char)
			continue
		}
		encoded.WriteByte('%')
		encoded.WriteByte(hexDigits[char>>4])
		encoded.WriteByte(hexDigits[char&0x0f])
	}
	return encoded.String()
}

func (c *RemoteClient) createNamespace(ctx context.Context, warehouse, namespace string) error {
	return c.warehouseCall(ctx, http.MethodPost, warehouse, []string{"namespaces"}, nil, map[string]any{"namespace": []string{namespace}, "properties": map[string]any{}}, nil)
}

func (c *RemoteClient) listNamespaces(ctx context.Context, warehouse, pageToken string) (map[string]any, error) {
	query := make(url.Values)
	if pageToken != "" {
		query.Set("pageToken", pageToken)
	}
	var out map[string]any
	err := c.warehouseCall(ctx, http.MethodGet, warehouse, []string{"namespaces"}, query, nil, &out)
	return out, err
}

func (c *RemoteClient) createTable(ctx context.Context, warehouse, namespace string, body map[string]any) (map[string]any, error) {
	var out map[string]any
	err := c.warehouseCall(ctx, http.MethodPost, warehouse, []string{"namespaces", namespace, "tables"}, nil, body, &out)
	return out, err
}

func (c *RemoteClient) listTables(ctx context.Context, warehouse, namespace string, pageSize int) (map[string]any, error) {
	return c.listTablesPage(ctx, warehouse, namespace, "", pageSize)
}

func (c *RemoteClient) listTablesPage(ctx context.Context, warehouse, namespace, pageToken string, pageSize int) (map[string]any, error) {
	query := make(url.Values)
	if pageToken != "" {
		query.Set("pageToken", pageToken)
	}
	if pageSize > 0 {
		query.Set("pageSize", strconv.Itoa(pageSize))
	}
	var out map[string]any
	err := c.warehouseCall(ctx, http.MethodGet, warehouse, []string{"namespaces", namespace, "tables"}, query, nil, &out)
	return out, err
}

func (c *RemoteClient) loadTable(ctx context.Context, warehouse, namespace, table string) (map[string]any, error) {
	var out map[string]any
	err := c.warehouseCall(ctx, http.MethodGet, warehouse, []string{"namespaces", namespace, "tables", table}, url.Values{"snapshots": []string{"all"}}, nil, &out)
	return out, err
}

func (c *RemoteClient) commitTable(ctx context.Context, warehouse, namespace, table string, body map[string]any) (map[string]any, error) {
	var out map[string]any
	err := c.warehouseCall(ctx, http.MethodPost, warehouse, []string{"namespaces", namespace, "tables", table}, nil, body, &out)
	return out, err
}

func (c *RemoteClient) dropTable(ctx context.Context, warehouse, namespace, table string, purge bool) error {
	query := make(url.Values)
	if purge {
		query.Set("purgeRequested", "true")
	}
	return c.warehouseCall(ctx, http.MethodDelete, warehouse, []string{"namespaces", namespace, "tables", table}, query, nil, nil)
}

func (c *RemoteClient) dropNamespace(ctx context.Context, warehouse, namespace string) error {
	return c.warehouseCall(ctx, http.MethodDelete, warehouse, []string{"namespaces", namespace}, nil, nil, nil)
}
