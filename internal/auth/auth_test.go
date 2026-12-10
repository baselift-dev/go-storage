package auth

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestParseBearerHS256(t *testing.T) {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"role":"authenticated","sub":"user-1"}`))
	token := header + "." + payload
	token += "." + sign(token, "test-secret")
	claims, err := ParseBearer("Bearer "+token, "test-secret")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Role != "authenticated" || claims.Sub != "user-1" {
		t.Fatalf("unexpected claims: %#v", claims)
	}
}

func TestMintRoleTokenProducesParseableBearer(t *testing.T) {
	token, err := MintRoleToken("test-secret", "service_role")
	if err != nil {
		t.Fatal(err)
	}
	claims, err := ParseBearer("Bearer "+token, "test-secret")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Role != "service_role" {
		t.Fatalf("role = %q, want service_role", claims.Role)
	}
}

func TestObjectSigningJWKUsesKidAndAlgorithm(t *testing.T) {
	key := ObjectSigningKey{Secret: "jwk-secret", KID: "storage-url-signing-key_test", Algorithm: "HS512"}
	token, err := MintObjectTokenWithKey(key, "bucket/file.txt", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token parts = %d", len(parts))
	}
	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	var header map[string]string
	if err := json.Unmarshal(headerRaw, &header); err != nil {
		t.Fatal(err)
	}
	if header["alg"] != "HS512" || header["kid"] != key.KID {
		t.Fatalf("unexpected JWK header: %#v", header)
	}
	if err := VerifyObjectTokenWithKey(token, key, "bucket/file.txt", "download"); err != nil {
		t.Fatalf("verify JWK token: %v", err)
	}
	if err := VerifyObjectTokenWithKey(token, ObjectSigningKey{Secret: "new-secret", KID: "storage-url-signing-key_new", Algorithm: "HS512"}, "bucket/file.txt", "download"); err == nil {
		t.Fatal("rotated JWK unexpectedly accepted old token")
	}
}

func TestUploadObjectTokenBindsOwnerAndUpsert(t *testing.T) {
	key := ObjectSigningKey{Secret: "upload-secret", KID: "upload-key", Algorithm: "HS512"}
	token, err := MintObjectTokenClaimsWithKey(key, ObjectTokenClaims{
		URL: "bucket/path.txt", Scope: "upload", Owner: "user-123", Upsert: true,
		Role: "authenticated", JWT: map[string]any{"role": "authenticated", "sub": "user-123", "plan": "pro"},
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := VerifyObjectTokenClaimsWithKey(token, key, "bucket/path.txt", "upload")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Owner != "user-123" || !claims.Upsert || claims.Role != "authenticated" || claims.JWT["sub"] != "user-123" {
		t.Fatalf("verified upload claims = %+v", claims)
	}
	if _, err := VerifyObjectTokenClaimsWithKey(token, key, "bucket/other.txt", "upload"); err == nil {
		t.Fatal("upload token was not bound to its object path")
	}
	if _, err := VerifyObjectTokenClaimsWithKey(token, key, "bucket/path.txt", "download"); err == nil {
		t.Fatal("upload token was accepted for download")
	}
}

func TestObjectTokenScopeCompatibilityAcrossLegacyAndJWKKeys(t *testing.T) {
	legacySecret := "legacy-scope-secret"
	hsJWK := JWK{
		Kty: "oct", Kid: "scope-hs512", Alg: "HS512",
		K: base64.RawURLEncoding.EncodeToString([]byte("scope-hs512-secret")),
	}
	hsKey, err := ObjectSigningKeyFromJWK(hsJWK)
	if err != nil {
		t.Fatal(err)
	}
	esPrivate := testES256PrivateJWK(t, "scope-es256")
	esKey, err := ObjectSigningKeyFromJWK(esPrivate)
	if err != nil {
		t.Fatal(err)
	}
	esPublic := esPrivate
	esPublic.D = ""

	testKeys := []struct {
		name             string
		key              ObjectSigningKey
		legacySecret     string
		defaultAlgorithm string
		jwks             JWKSet
	}{
		{name: "legacy-hs256", key: ObjectSigningKey{Secret: legacySecret, Algorithm: "HS256"}, legacySecret: legacySecret, defaultAlgorithm: "HS256"},
		{name: "hs512-jwk", key: hsKey, legacySecret: legacySecret, defaultAlgorithm: "HS256", jwks: JWKSet{Keys: []JWK{hsJWK}}},
		{name: "es256-jwk", key: esKey, legacySecret: legacySecret, defaultAlgorithm: "HS256", jwks: JWKSet{Keys: []JWK{esPublic}}},
	}
	shapes := []struct {
		name          string
		claims        map[string]any
		allowDownload bool
		allowUpload   bool
	}{
		{name: "scoped-download", claims: map[string]any{"scope": "download"}, allowDownload: true},
		{name: "scoped-upload", claims: map[string]any{"scope": "upload", "upsert": false}, allowUpload: true},
		{name: "legacy-download", claims: map[string]any{}, allowDownload: true},
		{name: "legacy-upload-upsert-false", claims: map[string]any{"upsert": false}, allowUpload: true},
	}

	for _, testKey := range testKeys {
		t.Run(testKey.name, func(t *testing.T) {
			jwksJSON, err := json.Marshal(testKey.jwks)
			if err != nil {
				t.Fatal(err)
			}
			for _, shape := range shapes {
				t.Run(shape.name, func(t *testing.T) {
					claims := map[string]any{"url": "bucket/scope.txt"}
					for key, value := range shape.claims {
						claims[key] = value
					}
					token := mintRawObjectTokenForTest(t, testKey.key, claims)
					for _, requested := range []struct {
						name  string
						allow bool
					}{{"download", shape.allowDownload}, {"upload", shape.allowUpload}} {
						_, verifyErr := VerifyObjectTokenClaimsWithJWKS(token, testKey.legacySecret, testKey.defaultAlgorithm, jwksJSON, "bucket/scope.txt", requested.name)
						if (verifyErr == nil) != requested.allow {
							t.Fatalf("scope %s verification error = %v, allow=%v", requested.name, verifyErr, requested.allow)
						}
					}
				})
			}
		})
	}
}

func mintRawObjectTokenForTest(t *testing.T, key ObjectSigningKey, raw map[string]any) string {
	t.Helper()
	resolved, err := resolveObjectSigningKey(key, true)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	raw["iat"] = now
	raw["exp"] = now + 60
	header := map[string]string{"alg": resolved.algorithm}
	if resolved.kid != "" {
		header["kid"] = resolved.kid
	}
	headerJSON, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	payloadJSON, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	message := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	signature, err := signObjectTokenMessage([]byte(message), resolved)
	if err != nil {
		t.Fatal(err)
	}
	return message + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func TestDownloadObjectTokenBindsImageTransformations(t *testing.T) {
	key := ObjectSigningKey{Secret: "signing-secret", KID: "storage-url-signing-key_1", Algorithm: "HS512"}
	token, err := MintObjectTokenClaimsWithKey(key, ObjectTokenClaims{
		URL:             "bucket/image.png",
		Scope:           "download",
		Transformations: "width:32,resizing_type:fill,quality:80",
		Format:          "webp",
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := VerifyObjectTokenClaimsWithKey(token, key, "bucket/image.png", "download")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Transformations != "width:32,resizing_type:fill,quality:80" || claims.Format != "webp" {
		t.Fatalf("unexpected protected transformation claims: %#v", claims)
	}
}

func TestES256ObjectSigningJWKInteroperability(t *testing.T) {
	privateJWK := testES256PrivateJWK(t, "storage-url-signing-key_ec-key")
	key, err := ObjectSigningKeyFromJWK(privateJWK)
	if err != nil {
		t.Fatal(err)
	}
	token, err := MintObjectTokenClaimsWithKey(key, ObjectTokenClaims{
		URL: "bucket/es256.txt", Scope: "download", Format: "webp",
	}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("token parts = %d", len(parts))
	}
	headerRaw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	var header map[string]string
	if err := json.Unmarshal(headerRaw, &header); err != nil {
		t.Fatal(err)
	}
	if header["alg"] != "ES256" || header["kid"] != privateJWK.Kid {
		t.Fatalf("unexpected ES256 header: %#v", header)
	}
	if _, exists := header["typ"]; exists {
		t.Fatalf("native JWK-signed header must not contain typ: %#v", header)
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatal(err)
	}
	if len(signature) != 64 {
		t.Fatalf("ES256 JWS signature length = %d, want IEEE-P1363 length 64", len(signature))
	}

	publicJWK := privateJWK
	publicJWK.D = ""
	// v1.73 emits bare UUID kids but still accepts its historical
	// storage-url-signing-key_<id> token form during rotation/migration.
	publicJWK.Kid = "ec-key"
	publicKey, err := ObjectSigningKeyFromJWK(publicJWK)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := VerifyObjectTokenClaimsWithKey(token, publicKey, "bucket/es256.txt", "download")
	if err != nil {
		t.Fatalf("verify ES256 object token with public JWK: %v", err)
	}
	if claims.Format != "webp" {
		t.Fatalf("verified ES256 claims = %#v", claims)
	}
	if _, err := MintObjectTokenWithKey(publicKey, "bucket/es256.txt", "download", time.Minute); err == nil {
		t.Fatal("public-only ES256 JWK unexpectedly minted a token")
	}

	set, err := json.Marshal(JWKSet{Keys: []JWK{publicJWK}})
	if err != nil {
		t.Fatal(err)
	}
	verified, err := VerifyJWT(token, "unused-legacy-secret", "HS256", set, time.Now())
	if err != nil {
		t.Fatalf("generic JOSE verifier rejected object token: %v", err)
	}
	if verified.Raw["url"] != "bucket/es256.txt" {
		t.Fatalf("verified generic JWT claims = %#v", verified.Raw)
	}
}

func TestES256ObjectSigningRejectsWrongOrMalformedKeys(t *testing.T) {
	privateJWK := testES256PrivateJWK(t, "ec-key")
	key, err := ObjectSigningKeyFromJWK(privateJWK)
	if err != nil {
		t.Fatal(err)
	}
	token, err := MintObjectTokenWithKey(key, "bucket/object", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	wrongJWK := testES256PrivateJWK(t, "ec-key")
	wrongJWK.D = ""
	wrongKey, err := ObjectSigningKeyFromJWK(wrongJWK)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyObjectTokenWithKey(token, wrongKey, "bucket/object", "download"); err == nil {
		t.Fatal("wrong ES256 public key unexpectedly verified token")
	}

	mismatch := privateJWK
	mismatch.D = testES256PrivateJWK(t, "other").D
	if _, err := ObjectSigningKeyFromJWK(mismatch); err == nil || !strings.Contains(err.Error(), "do not match") {
		t.Fatalf("mismatched public/private JWK error = %v", err)
	}

	unsupported := privateJWK
	unsupported.Alg = "ES384"
	if _, err := ObjectSigningKeyFromJWK(unsupported); err == nil {
		t.Fatal("ES384 URL-signing JWK unexpectedly accepted")
	}

	parts := strings.Split(token, ".")
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatal(err)
	}
	signature[len(signature)-1] ^= 1
	tampered := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString(signature)
	if err := VerifyObjectTokenWithKey(tampered, key, "bucket/object", "download"); err == nil {
		t.Fatal("tampered ES256 signature unexpectedly verified")
	}
}

func TestVerifyNativeJoseES256ObjectTokenFixture(t *testing.T) {
	// Generated by the jose version bundled in the running Storage 1.73.0
	// image. The signature is the raw 64-byte IEEE-P1363 JWS representation.
	publicKey, err := ObjectSigningKeyFromJWK(JWK{
		Kty: "EC", Kid: "native-es256-fixture", Alg: "ES256", Crv: "P-256",
		X: "tjsIC-M5Vdxwal6HCaSRxGmHurYGgnL8JqgRlVqyF1E",
		Y: "L-sONOf9tIFwPurBZMTDKzMYjU01bDy8W_K3hD_Gf4U",
	})
	if err != nil {
		t.Fatal(err)
	}
	const token = "eyJraWQiOiJuYXRpdmUtZXMyNTYtZml4dHVyZSIsImFsZyI6IkVTMjU2In0.eyJ1cmwiOiJidWNrZXQvbmF0aXZlLWZpeHR1cmUudHh0Iiwic2NvcGUiOiJkb3dubG9hZCIsImZvcm1hdCI6IndlYnAiLCJpYXQiOjE4OTM0NTYwMDAsImV4cCI6NDEwMjQ0NDgwMH0.ziCtFEZ4p0fB9rQZcFOunxZfj3uLzjvZKnoj3J7F2aN7mPDlCuoXCo67VNhH7adUh9gK88hGneaJVekvdcaM5w"
	claims, err := VerifyObjectTokenClaimsWithKey(token, publicKey, "bucket/native-fixture.txt", "download")
	if err != nil {
		t.Fatalf("verify native jose ES256 fixture: %v", err)
	}
	if claims.Format != "webp" || claims.Exp != 4102444800 {
		t.Fatalf("native fixture claims = %#v", claims)
	}
}

func TestObjectSigningKeyFromHMACJWKPreservesHS512(t *testing.T) {
	secret := []byte("native-compatible-hs512-secret")
	key, err := ObjectSigningKeyFromJWK(JWK{
		Kty: "oct", Kid: "hs-key", Alg: "HS512", K: base64.RawURLEncoding.EncodeToString(secret),
	})
	if err != nil {
		t.Fatal(err)
	}
	token, err := MintObjectTokenWithKey(key, "bucket/hs512", "download", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyObjectTokenWithKey(token, key, "bucket/hs512", "download"); err != nil {
		t.Fatalf("verify converted HS512 JWK: %v", err)
	}
}

func testES256PrivateJWK(t *testing.T, kid string) JWK {
	t.Helper()
	jwk, err := GenerateES256ObjectSigningJWK()
	if err != nil {
		t.Fatal(err)
	}
	jwk.Kid = kid
	return jwk
}

func TestNumericJWTExpirationSecondsUsesNativeAbsoluteBound(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	maximum := maxAbsoluteJWTExpirationSeconds - now.Unix()
	if !ValidNumericJWTExpirationSeconds(maximum, now) {
		t.Fatal("native maximum relative expiration was rejected")
	}
	if ValidNumericJWTExpirationSeconds(maximum+1, now) || ValidNumericJWTExpirationSeconds(0, now) {
		t.Fatal("out-of-range relative expiration was accepted")
	}
}

func TestMintObjectTokenWithKeySecondsDoesNotOverflowDuration(t *testing.T) {
	key := ObjectSigningKey{Secret: "seconds-secret", Algorithm: "HS256"}
	// This is above time.Duration's maximum whole-second value. The signed JWT
	// still has a valid int64 NumericDate and must not wrap into the past.
	const expiresIn = int64(10_000_000_000)
	token, err := MintObjectTokenWithKeySeconds(key, "bucket/large-expiry", "download", expiresIn)
	if err != nil {
		t.Fatal(err)
	}
	claims, err := VerifyObjectTokenClaimsWithKey(token, key, "bucket/large-expiry", "download")
	if err != nil {
		t.Fatal(err)
	}
	if claims.Exp-claims.Iat != expiresIn {
		t.Fatalf("expiration delta = %d, want %d", claims.Exp-claims.Iat, expiresIn)
	}
}
