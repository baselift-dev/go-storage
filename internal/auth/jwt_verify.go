package auth

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var bearerPrefix = regexp.MustCompile(`(?i)^Bearer\s+`)

const (
	maxJWTBytes  = 64 << 10
	maxJWKSBytes = 1 << 20
	maxJWKKeys   = 256
)

// JWKSet is the public-key configuration accepted by native Storage. The
// verifier intentionally accepts the same key families as jose in the native
// service while keeping remote key URLs disabled: all trust material must be
// supplied by the tenant control record.
type JWKSet struct {
	Keys []JWK `json:"keys"`
}

type JWK struct {
	Kty string `json:"kty"`
	Kid string `json:"kid,omitempty"`
	Alg string `json:"alg,omitempty"`
	Use string `json:"use,omitempty"`
	Crv string `json:"crv,omitempty"`
	K   string `json:"k,omitempty"`
	N   string `json:"n,omitempty"`
	E   string `json:"e,omitempty"`
	X   string `json:"x,omitempty"`
	Y   string `json:"y,omitempty"`
	D   string `json:"d,omitempty"`
}

type jwtHeader struct {
	Algorithm string
	KeyID     string
}

// ParseBearerWithJWKS verifies a bearer token against the legacy symmetric
// secret and an optional tenant JWKS. Selection mirrors native Storage:
// tokens without a kid and using the configured legacy algorithm prefer the
// legacy secret; keyed tokens select a compatible JWK. No jku/x5u network
// lookup is ever performed.
func ParseBearerWithJWKS(header, secret, defaultAlgorithm string, jwksJSON []byte) (Claims, error) {
	prefix := bearerPrefix.FindString(header)
	if prefix == "" {
		return Claims{}, fmt.Errorf("missing bearer token")
	}
	token := strings.TrimPrefix(header, prefix)
	if token == "" || strings.TrimSpace(token) != token {
		return Claims{}, fmt.Errorf("invalid JWT")
	}
	return VerifyJWT(token, secret, defaultAlgorithm, jwksJSON, time.Now().UTC())
}

// VerifyJWT verifies a compact JWT and returns the claims forwarded to
// PostgreSQL RLS. now is explicit so expiry and not-before boundaries can be
// tested without weakening production validation.
func VerifyJWT(token, secret, defaultAlgorithm string, jwksJSON []byte, now time.Time) (Claims, error) {
	if len(token) == 0 || len(token) > maxJWTBytes {
		return Claims{}, fmt.Errorf("invalid JWT")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Claims{}, fmt.Errorf("invalid JWT")
	}
	headerBytes, err := decodeJWTPart(parts[0], "header")
	if err != nil {
		return Claims{}, err
	}
	payloadBytes, err := decodeJWTPart(parts[1], "payload")
	if err != nil {
		return Claims{}, err
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) == 0 {
		return Claims{}, fmt.Errorf("invalid JWT signature")
	}

	headerValues, err := decodeUniqueJSONObject(headerBytes)
	if err != nil {
		return Claims{}, fmt.Errorf("invalid JWT header: %w", err)
	}
	headerAlg, ok := headerValues["alg"].(string)
	if !ok || headerAlg == "" || headerAlg == "none" {
		return Claims{}, fmt.Errorf("invalid JWT algorithm")
	}
	keyID, _ := headerValues["kid"].(string)
	if crit, exists := headerValues["crit"]; exists {
		if values, ok := crit.([]any); !ok || len(values) != 0 {
			return Claims{}, fmt.Errorf("unsupported JWT critical header")
		}
	}
	if encoded, exists := headerValues["b64"]; exists {
		if value, ok := encoded.(bool); !ok || !value {
			return Claims{}, fmt.Errorf("unsupported JWT payload encoding")
		}
	}

	set, err := parseJWKSet(jwksJSON)
	if err != nil {
		return Claims{}, err
	}
	if defaultAlgorithm == "" {
		defaultAlgorithm = "HS256"
	}
	if !jwtAlgorithmAllowed(headerAlg, defaultAlgorithm, set.Keys) {
		return Claims{}, fmt.Errorf("JWT algorithm %q is not allowed", headerAlg)
	}
	message := []byte(parts[0] + "." + parts[1])
	if err := verifyJWTSignature(message, signature, jwtHeader{Algorithm: headerAlg, KeyID: keyID}, secret, defaultAlgorithm, set.Keys); err != nil {
		return Claims{}, err
	}

	raw, err := decodeUniqueJSONObject(payloadBytes)
	if err != nil {
		return Claims{}, fmt.Errorf("invalid JWT payload: %w", err)
	}
	if err := validateJWTTimeClaims(raw, now); err != nil {
		return Claims{}, err
	}
	role, _ := raw["role"].(string)
	if role == "" {
		// Native Storage's PostgreSQL connection falls back to the anon role
		// when a valid JWT does not carry a role claim. Defaulting to
		// authenticated here would silently grant broader RLS privileges.
		role = "anon"
	}
	sub, _ := raw["sub"].(string)
	return Claims{Role: role, Sub: sub, Raw: raw}, nil
}

func decodeJWTPart(encoded, name string) ([]byte, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil || len(decoded) == 0 {
		return nil, fmt.Errorf("invalid JWT %s", name)
	}
	return decoded, nil
}

func parseJWKSet(raw []byte) (JWKSet, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return JWKSet{}, nil
	}
	if len(raw) > maxJWKSBytes {
		return JWKSet{}, fmt.Errorf("JWT JWKS is too large")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var set JWKSet
	if err := decoder.Decode(&set); err != nil {
		return JWKSet{}, fmt.Errorf("invalid JWT JWKS: %w", err)
	}
	if err := requireJSONEnd(decoder); err != nil {
		return JWKSet{}, fmt.Errorf("invalid JWT JWKS: %w", err)
	}
	if len(set.Keys) > maxJWKKeys {
		return JWKSet{}, fmt.Errorf("JWT JWKS contains too many keys")
	}
	return set, nil
}

func requireJSONEnd(decoder *json.Decoder) error {
	var extra any
	err := decoder.Decode(&extra)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("multiple JSON values")
	}
	return err
}

func jwtAlgorithmAllowed(algorithm, configured string, keys []JWK) bool {
	if algorithm == configured && knownJWTAlgorithm(algorithm) {
		return true
	}
	for _, key := range keys {
		switch key.Kty {
		case "oct":
			if key.K != "" && isHMACAlgorithm(algorithm) {
				return true
			}
		case "RSA":
			if isRSAAlgorithm(algorithm) {
				return true
			}
		case "EC":
			if isECDSAAlgorithm(algorithm) {
				return true
			}
		case "OKP":
			if key.Crv == "Ed25519" && algorithm == "EdDSA" {
				return true
			}
		}
	}
	return false
}

func knownJWTAlgorithm(algorithm string) bool {
	return isHMACAlgorithm(algorithm) || isRSAAlgorithm(algorithm) || isECDSAAlgorithm(algorithm) || algorithm == "EdDSA"
}

func isHMACAlgorithm(algorithm string) bool {
	return algorithm == "HS256" || algorithm == "HS384" || algorithm == "HS512"
}

func isRSAAlgorithm(algorithm string) bool {
	return algorithm == "RS256" || algorithm == "RS384" || algorithm == "RS512"
}

func isECDSAAlgorithm(algorithm string) bool {
	return algorithm == "ES256" || algorithm == "ES384" || algorithm == "ES512"
}

func verifyJWTSignature(message, signature []byte, header jwtHeader, secret, configured string, keys []JWK) error {
	if isHMACAlgorithm(header.Algorithm) {
		key := []byte(secret)
		if !(header.KeyID == "" && header.Algorithm == configured) {
			if selected := selectHMACJWK(keys, header.KeyID); selected != nil {
				var err error
				key, err = decodeJWKBase64(selected.K)
				if err != nil {
					return fmt.Errorf("invalid JWT JWK: %w", err)
				}
			}
		}
		if len(key) == 0 {
			return fmt.Errorf("JWT verification is not configured")
		}
		var hashFunc func() hash.Hash
		switch header.Algorithm {
		case "HS256":
			hashFunc = sha256.New
		case "HS384":
			hashFunc = sha512.New384
		case "HS512":
			hashFunc = sha512.New
		}
		mac := hmac.New(hashFunc, key)
		_, _ = mac.Write(message)
		want := mac.Sum(nil)
		if len(want) != len(signature) || subtle.ConstantTimeCompare(want, signature) != 1 {
			return fmt.Errorf("invalid JWT signature")
		}
		return nil
	}

	key := selectAsymmetricJWK(keys, header)
	if key == nil {
		return fmt.Errorf("no matching JWT JWK")
	}
	if key.Alg != "" && key.Alg != header.Algorithm {
		return fmt.Errorf("JWT JWK algorithm mismatch")
	}
	digest, hashAlgorithm, err := jwtDigest(header.Algorithm, message)
	if err != nil {
		return err
	}
	switch {
	case isRSAAlgorithm(header.Algorithm):
		publicKey, err := rsaKeyFromJWK(*key)
		if err != nil {
			return err
		}
		if err := rsa.VerifyPKCS1v15(publicKey, hashAlgorithm, digest, signature); err != nil {
			return fmt.Errorf("invalid JWT signature")
		}
	case isECDSAAlgorithm(header.Algorithm):
		publicKey, size, err := ecdsaKeyFromJWK(*key, header.Algorithm)
		if err != nil {
			return err
		}
		if len(signature) != size*2 {
			return fmt.Errorf("invalid JWT signature")
		}
		r := new(big.Int).SetBytes(signature[:size])
		s := new(big.Int).SetBytes(signature[size:])
		if r.Sign() <= 0 || s.Sign() <= 0 || !ecdsa.Verify(publicKey, digest, r, s) {
			return fmt.Errorf("invalid JWT signature")
		}
	case header.Algorithm == "EdDSA":
		publicKey, err := ed25519KeyFromJWK(*key)
		if err != nil {
			return err
		}
		if !ed25519.Verify(publicKey, message, signature) {
			return fmt.Errorf("invalid JWT signature")
		}
	default:
		return fmt.Errorf("invalid JWT algorithm")
	}
	return nil
}

func selectHMACJWK(keys []JWK, kid string) *JWK {
	for i := range keys {
		key := &keys[i]
		if key.Kty == "oct" && key.K != "" && (key.Kid == "" || urlSigningKIDsMatch(key.Kid, kid)) {
			return key
		}
	}
	return nil
}

func selectAsymmetricJWK(keys []JWK, header jwtHeader) *JWK {
	wantType := "RSA"
	if isECDSAAlgorithm(header.Algorithm) {
		wantType = "EC"
	} else if header.Algorithm == "EdDSA" {
		wantType = "OKP"
	}
	for i := range keys {
		key := &keys[i]
		kidMatches := (key.Kid == "" && header.KeyID == "") || urlSigningKIDsMatch(key.Kid, header.KeyID)
		if key.Kty == wantType && kidMatches {
			return key
		}
	}
	return nil
}

func jwtDigest(algorithm string, message []byte) ([]byte, crypto.Hash, error) {
	switch algorithm {
	case "RS256", "ES256":
		digest := sha256.Sum256(message)
		return digest[:], crypto.SHA256, nil
	case "RS384", "ES384":
		digest := sha512.Sum384(message)
		return digest[:], crypto.SHA384, nil
	case "RS512", "ES512":
		digest := sha512.Sum512(message)
		return digest[:], crypto.SHA512, nil
	case "EdDSA":
		return nil, 0, nil
	default:
		return nil, 0, fmt.Errorf("invalid JWT algorithm")
	}
}

func rsaKeyFromJWK(key JWK) (*rsa.PublicKey, error) {
	modulus, err := decodeJWKBase64(key.N)
	if err != nil || len(modulus) == 0 {
		return nil, fmt.Errorf("invalid RSA JWT JWK modulus")
	}
	exponentBytes, err := decodeJWKBase64(key.E)
	if err != nil || len(exponentBytes) == 0 || len(exponentBytes) > 4 {
		return nil, fmt.Errorf("invalid RSA JWT JWK exponent")
	}
	exponent := 0
	for _, value := range exponentBytes {
		exponent = exponent<<8 | int(value)
	}
	if exponent < 3 || exponent&1 == 0 {
		return nil, fmt.Errorf("invalid RSA JWT JWK exponent")
	}
	publicKey := &rsa.PublicKey{N: new(big.Int).SetBytes(modulus), E: exponent}
	if publicKey.N.Sign() <= 0 {
		return nil, fmt.Errorf("invalid RSA JWT JWK modulus")
	}
	return publicKey, nil
}

func ecdsaKeyFromJWK(key JWK, algorithm string) (*ecdsa.PublicKey, int, error) {
	var curve elliptic.Curve
	var size int
	switch algorithm {
	case "ES256":
		curve, size = elliptic.P256(), 32
		if key.Crv != "P-256" {
			return nil, 0, fmt.Errorf("JWT EC curve does not match algorithm")
		}
	case "ES384":
		curve, size = elliptic.P384(), 48
		if key.Crv != "P-384" {
			return nil, 0, fmt.Errorf("JWT EC curve does not match algorithm")
		}
	case "ES512":
		curve, size = elliptic.P521(), 66
		if key.Crv != "P-521" {
			return nil, 0, fmt.Errorf("JWT EC curve does not match algorithm")
		}
	default:
		return nil, 0, fmt.Errorf("invalid JWT EC algorithm")
	}
	x, err := decodeJWKBase64(key.X)
	if err != nil || len(x) != size {
		return nil, 0, fmt.Errorf("invalid EC JWT JWK x coordinate")
	}
	y, err := decodeJWKBase64(key.Y)
	if err != nil || len(y) != size {
		return nil, 0, fmt.Errorf("invalid EC JWT JWK y coordinate")
	}
	publicKey := &ecdsa.PublicKey{Curve: curve, X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
	if !curve.IsOnCurve(publicKey.X, publicKey.Y) {
		return nil, 0, fmt.Errorf("invalid EC JWT JWK point")
	}
	return publicKey, size, nil
}

func ed25519KeyFromJWK(key JWK) (ed25519.PublicKey, error) {
	if key.Crv != "Ed25519" {
		return nil, fmt.Errorf("unsupported OKP JWT curve %q", key.Crv)
	}
	value, err := decodeJWKBase64(key.X)
	if err != nil || len(value) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid Ed25519 JWT JWK")
	}
	return ed25519.PublicKey(value), nil
}

func decodeJWKBase64(value string) ([]byte, error) {
	if value == "" {
		return nil, fmt.Errorf("empty base64url value")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, err
	}
	return decoded, nil
}

func validateJWTTimeClaims(raw map[string]any, now time.Time) error {
	if value, ok := raw["exp"]; ok {
		expiration, err := numericDate(value)
		if err != nil {
			return fmt.Errorf("invalid JWT exp claim")
		}
		if float64(now.UnixNano())/float64(time.Second) >= expiration {
			return fmt.Errorf("JWT has expired")
		}
	}
	if value, ok := raw["nbf"]; ok {
		notBefore, err := numericDate(value)
		if err != nil {
			return fmt.Errorf("invalid JWT nbf claim")
		}
		if float64(now.UnixNano())/float64(time.Second) < notBefore {
			return fmt.Errorf("JWT is not active")
		}
	}
	return nil
}

func numericDate(value any) (float64, error) {
	switch number := value.(type) {
	case json.Number:
		parsed, err := strconv.ParseFloat(number.String(), 64)
		if err != nil || parsed != parsed {
			return 0, fmt.Errorf("invalid numeric date")
		}
		return parsed, nil
	case float64:
		if number != number {
			return 0, fmt.Errorf("invalid numeric date")
		}
		return number, nil
	default:
		return 0, fmt.Errorf("invalid numeric date")
	}
}

// decodeUniqueJSONObject parses JSON while rejecting duplicate keys at every
// object depth. encoding/json otherwise silently accepts the last duplicate,
// which can make security middleware disagree about alg or time claims.
func decodeUniqueJSONObject(data []byte) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	value, err := decodeUniqueJSONValue(decoder)
	if err != nil {
		return nil, err
	}
	if err := requireJSONEnd(decoder); err != nil {
		return nil, err
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected JSON object")
	}
	return object, nil
}

func decodeUniqueJSONValue(decoder *json.Decoder) (any, error) {
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	switch delimiter := token.(type) {
	case json.Delim:
		switch delimiter {
		case '{':
			object := map[string]any{}
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return nil, err
				}
				key, ok := keyToken.(string)
				if !ok {
					return nil, fmt.Errorf("invalid JSON object key")
				}
				if _, duplicate := object[key]; duplicate {
					return nil, fmt.Errorf("duplicate JSON key %q", key)
				}
				value, err := decodeUniqueJSONValue(decoder)
				if err != nil {
					return nil, err
				}
				object[key] = value
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim('}') {
				return nil, fmt.Errorf("unterminated JSON object")
			}
			return object, nil
		case '[':
			array := []any{}
			for decoder.More() {
				value, err := decodeUniqueJSONValue(decoder)
				if err != nil {
					return nil, err
				}
				array = append(array, value)
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim(']') {
				return nil, fmt.Errorf("unterminated JSON array")
			}
			return array, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter")
		}
	case string, json.Number, bool, nil:
		return token, nil
	default:
		return nil, fmt.Errorf("invalid JSON value")
	}
}
