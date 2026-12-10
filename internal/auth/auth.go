package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"hash"
	"strings"
	"time"
)

// Claims is the JWT subset forwarded to PostgreSQL as request.jwt.claims.
// Supabase policies conventionally inspect sub, role and app_metadata fields.
type Claims struct {
	Role string         `json:"role"`
	Sub  string         `json:"sub"`
	Raw  map[string]any `json:"-"`
}

func (c Claims) IsServiceRole() bool { return c.Role == "service_role" }

func ParseBearer(header, secret string) (Claims, error) {
	return ParseBearerWithJWKS(header, secret, "HS256", nil)
}

func sign(message, secret string) string {
	return signWithAlgorithm(message, secret, "HS256")
}

// ObjectSigningKey represents either the legacy JWT secret or an active
// tenant URL-signing JWK. Secret is used by HMAC keys; JWK carries an EC
// public/private key for ES256 URL signing.
type ObjectSigningKey struct {
	Secret    string
	KID       string
	Algorithm string
	JWK       *JWK
}

// ObjectTokenClaims are the trusted values carried by a signed object URL.
// Owner and Upsert are meaningful only for upload tokens; keeping them in the
// signed payload lets the unauthenticated execution request use exactly the
// operation that passed RLS when the URL was minted.
type ObjectTokenClaims struct {
	URL             string         `json:"url"`
	VersionID       string         `json:"versionId,omitempty"`
	Scope           string         `json:"scope"`
	Owner           string         `json:"owner,omitempty"`
	Upsert          bool           `json:"upsert,omitempty"`
	Role            string         `json:"role,omitempty"`
	JWT             map[string]any `json:"jwt,omitempty"`
	Transformations string         `json:"transformations,omitempty"`
	Format          string         `json:"format,omitempty"`
	Iat             int64          `json:"iat"`
	Exp             int64          `json:"exp"`
}

func legacyObjectSigningKey(secret string) ObjectSigningKey {
	return ObjectSigningKey{Secret: secret, Algorithm: "HS256"}
}

func signWithAlgorithm(message, secret, algorithm string) string {
	var hash func() hash.Hash
	switch algorithm {
	case "HS256":
		hash = sha256.New
	case "HS384":
		hash = sha512.New384
	case "HS512":
		hash = sha512.New
	default:
		return ""
	}
	h := hmac.New(hash, []byte(secret))
	_, _ = h.Write([]byte(message))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

// MintRoleToken returns a conventional HS256 bearer token for a Storage role.
// The admin API uses this only to provide a usable bootstrap anon/service key
// for a tenant that has not supplied explicit keys yet.
func MintRoleToken(secret, role string) (string, error) {
	if secret == "" || role == "" {
		return "", fmt.Errorf("invalid JWT signing configuration")
	}
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload, err := json.Marshal(map[string]any{"role": role})
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	message := header + "." + encoded
	return message + "." + sign(message, secret), nil
}

// MintObjectToken creates the HMAC-signed URL token used by the public object
// download/upload routes. It intentionally uses the same HS256 wire shape as
// Storage's legacy signing tokens so callers do not need a second credential.
func MintObjectToken(secret, objectPath, scope string, expiresIn time.Duration) (string, error) {
	return MintObjectTokenWithKey(legacyObjectSigningKey(secret), objectPath, scope, expiresIn)
}

// MintObjectTokenWithKey emits the same compact JWS shape as Storage. Active
// URL-signing JWKs retain their kid and algorithm (HS512 or ES256), while the
// legacy secret remains HS256 for compatibility.
func MintObjectTokenWithKey(key ObjectSigningKey, objectPath, scope string, expiresIn time.Duration) (string, error) {
	return MintObjectTokenClaimsWithKey(key, ObjectTokenClaims{URL: objectPath, Scope: scope}, expiresIn)
}

// MintObjectTokenClaimsWithKey signs an object token with operation-specific
// claims. Callers must complete their RLS authorization check before minting.
func MintObjectTokenClaimsWithKey(key ObjectSigningKey, claims ObjectTokenClaims, expiresIn time.Duration) (string, error) {
	if expiresIn <= 0 {
		return "", fmt.Errorf("invalid signing configuration")
	}
	now := time.Now()
	return mintObjectTokenClaimsWithKey(key, claims, now.Unix(), now.Add(expiresIn).Unix())
}

const maxAbsoluteJWTExpirationSeconds int64 = 9007199254740

// ValidNumericJWTExpirationSeconds enforces the same absolute NumericDate
// ceiling used by native Storage (floor(Number.MAX_SAFE_INTEGER / 1000)). It
// avoids converting user-controlled seconds to time.Duration, whose ~292-year
// limit would otherwise overflow before the JWT is built.
func ValidNumericJWTExpirationSeconds(expiresIn int64, now time.Time) bool {
	return expiresIn >= 1 && now.Unix() >= 0 && expiresIn <= maxAbsoluteJWTExpirationSeconds-now.Unix()
}

func MintObjectTokenWithKeySeconds(key ObjectSigningKey, objectPath, scope string, expiresIn int64) (string, error) {
	return MintObjectTokenClaimsWithKeySeconds(key, ObjectTokenClaims{URL: objectPath, Scope: scope}, expiresIn)
}

func MintObjectTokenClaimsWithKeySeconds(key ObjectSigningKey, claims ObjectTokenClaims, expiresIn int64) (string, error) {
	now := time.Now()
	if !ValidNumericJWTExpirationSeconds(expiresIn, now) {
		return "", fmt.Errorf("invalid expiresIn")
	}
	return mintObjectTokenClaimsWithKey(key, claims, now.Unix(), now.Unix()+expiresIn)
}

func mintObjectTokenClaimsWithKey(key ObjectSigningKey, claims ObjectTokenClaims, issuedAt, expiresAt int64) (string, error) {
	if claims.URL == "" || (claims.Scope != "download" && claims.Scope != "upload") {
		return "", fmt.Errorf("invalid object token claims")
	}
	resolved, err := resolveObjectSigningKey(key, true)
	if err != nil {
		return "", err
	}
	headerValues := map[string]string{"alg": resolved.algorithm}
	if resolved.kid != "" {
		headerValues["kid"] = resolved.kid
	}
	headerData, err := json.Marshal(headerValues)
	if err != nil {
		return "", err
	}
	header := base64.RawURLEncoding.EncodeToString(headerData)
	claims.Iat = issuedAt
	claims.Exp = expiresAt
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	encoded := base64.RawURLEncoding.EncodeToString(payload)
	message := header + "." + encoded
	signature, err := signObjectTokenMessage([]byte(message), resolved)
	if err != nil {
		return "", err
	}
	return message + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func VerifyObjectToken(token, secret, objectPath, scope string) error {
	return VerifyObjectTokenWithKey(token, legacyObjectSigningKey(secret), objectPath, scope)
}

func VerifyObjectTokenWithKey(token string, key ObjectSigningKey, objectPath, scope string) error {
	_, err := VerifyObjectTokenClaimsWithKey(token, key, objectPath, scope)
	return err
}

// VerifyObjectTokenClaimsWithKey verifies path, scope, expiry and signature and
// returns the operation values protected by that signature.
func VerifyObjectTokenClaimsWithKey(token string, key ObjectSigningKey, objectPath, scope string) (ObjectTokenClaims, error) {
	var zero ObjectTokenClaims
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	resolved, err := resolveObjectSigningKey(key, false)
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	headerData, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	var header struct {
		Algorithm string `json:"alg"`
		KID       string `json:"kid"`
	}
	if err := json.Unmarshal(headerData, &header); err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	if header.Algorithm != resolved.algorithm || (resolved.kid != "" && !urlSigningKIDsMatch(resolved.kid, header.KID)) {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !verifyObjectTokenMessage([]byte(parts[0]+"."+parts[1]), signature, resolved) {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	raw, err := decodeUniqueJSONObject(payload)
	if err != nil || !objectTokenScopeAllowed(raw, scope) {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	var values ObjectTokenClaims
	if err := json.Unmarshal(encoded, &values); err != nil || values.URL != objectPath || time.Now().Unix() >= values.Exp {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	return values, nil
}

// objectTokenScopeAllowed keeps new action-bound tokens isolated while
// retaining the native compatibility rule for pre-scope tokens. Historical
// upload tokens are identified by the *presence* of upsert (including false);
// historical download tokens have neither scope nor upsert.
func objectTokenScopeAllowed(raw map[string]any, required string) bool {
	if value, present := raw["scope"]; present {
		scope, ok := value.(string)
		return ok && scope == required
	}
	_, hasUpsert := raw["upsert"]
	switch required {
	case "download":
		return !hasUpsert
	case "upload":
		return hasUpsert
	default:
		return false
	}
}
