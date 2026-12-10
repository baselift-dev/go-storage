package auth

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// VerifyObjectTokenClaimsWithJWKS mirrors the native signed-URL verification
// path: the legacy tenant secret remains valid while any compatible active JWK
// can verify a keyed token. This is intentionally broader than the selected
// URL-signing key because native Storage verifies against the tenant's complete
// active JWKS set.
func VerifyObjectTokenClaimsWithJWKS(token, legacySecret, defaultAlgorithm string, jwksJSON []byte, objectPath, scope string) (ObjectTokenClaims, error) {
	var zero ObjectTokenClaims
	if len(token) == 0 || len(token) > maxJWTBytes {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	headerBytes, err := decodeJWTPart(parts[0], "header")
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	headerValues, err := decodeUniqueJSONObject(headerBytes)
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	algorithm, ok := headerValues["alg"].(string)
	if !ok || algorithm == "" || algorithm == "none" {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	kid, _ := headerValues["kid"].(string)
	if crit, exists := headerValues["crit"]; exists {
		if values, valid := crit.([]any); !valid || len(values) != 0 {
			return zero, fmt.Errorf("invalid signed URL token")
		}
	}
	if encoded, exists := headerValues["b64"]; exists {
		if value, valid := encoded.(bool); !valid || !value {
			return zero, fmt.Errorf("invalid signed URL token")
		}
	}

	set, err := parseJWKSet(jwksJSON)
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	if defaultAlgorithm == "" {
		defaultAlgorithm = "HS256"
	}
	if !jwtAlgorithmAllowed(algorithm, defaultAlgorithm, set.Keys) {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) == 0 {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	if err := verifyJWTSignature([]byte(parts[0]+"."+parts[1]), signature, jwtHeader{Algorithm: algorithm, KeyID: kid}, legacySecret, defaultAlgorithm, set.Keys); err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}

	payload, err := decodeJWTPart(parts[1], "payload")
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	raw, err := decodeUniqueJSONObject(payload)
	if err != nil || validateJWTTimeClaims(raw, time.Now().UTC()) != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	var values ObjectTokenClaims
	if err := json.Unmarshal(encoded, &values); err != nil || values.URL != objectPath || !objectTokenScopeAllowed(raw, scope) || values.Exp <= time.Now().Unix() {
		return zero, fmt.Errorf("invalid signed URL token")
	}
	return values, nil
}
