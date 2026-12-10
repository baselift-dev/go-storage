package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"strings"
	"testing"
	"time"
)

func TestVerifyJWTKeyFamilies(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	payload := map[string]any{"sub": "user-a", "role": "authenticated", "exp": now.Unix() + 60}

	t.Run("legacy HS256", func(t *testing.T) {
		token := testHMACToken(t, map[string]any{"alg": "HS256"}, payload, "legacy-secret", "HS256")
		claims, err := VerifyJWT(token, "legacy-secret", "HS256", nil, now)
		if err != nil || claims.Sub != "user-a" || claims.Role != "authenticated" {
			t.Fatalf("claims = %#v, err = %v", claims, err)
		}
	})

	t.Run("keyed HS512", func(t *testing.T) {
		key := []byte("a separate tenant hmac key with enough entropy")
		jwks := testJWKS(t, JWK{Kty: "oct", Kid: "hmac-1", Alg: "HS512", K: base64.RawURLEncoding.EncodeToString(key)})
		token := testHMACToken(t, map[string]any{"alg": "HS512", "kid": "hmac-1"}, payload, string(key), "HS512")
		claims, err := VerifyJWT(token, "wrong-legacy-secret", "HS256", jwks, now)
		if err != nil || claims.Sub != "user-a" {
			t.Fatalf("claims = %#v, err = %v", claims, err)
		}
	})

	t.Run("RS256", func(t *testing.T) {
		privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		exponent := big.NewInt(int64(privateKey.PublicKey.E)).Bytes()
		jwk := JWK{
			Kty: "RSA", Kid: "rsa-1", Alg: "RS256",
			N: base64.RawURLEncoding.EncodeToString(privateKey.PublicKey.N.Bytes()),
			E: base64.RawURLEncoding.EncodeToString(exponent),
		}
		token := testSignedToken(t, map[string]any{"alg": "RS256", "kid": "rsa-1"}, payload, func(message []byte) []byte {
			digest := sha256.Sum256(message)
			signature, signErr := rsa.SignPKCS1v15(rand.Reader, privateKey, crypto.SHA256, digest[:])
			if signErr != nil {
				t.Fatal(signErr)
			}
			return signature
		})
		claims, err := VerifyJWT(token, "legacy-secret", "HS256", testJWKS(t, jwk), now)
		if err != nil || claims.Sub != "user-a" {
			t.Fatalf("claims = %#v, err = %v", claims, err)
		}
	})

	t.Run("ES256", func(t *testing.T) {
		privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		jwk := JWK{
			Kty: "EC", Kid: "ec-1", Alg: "ES256", Crv: "P-256",
			X: base64.RawURLEncoding.EncodeToString(privateKey.X.FillBytes(make([]byte, 32))),
			Y: base64.RawURLEncoding.EncodeToString(privateKey.Y.FillBytes(make([]byte, 32))),
		}
		token := testSignedToken(t, map[string]any{"alg": "ES256", "kid": "ec-1"}, payload, func(message []byte) []byte {
			digest := sha256.Sum256(message)
			r, s, signErr := ecdsa.Sign(rand.Reader, privateKey, digest[:])
			if signErr != nil {
				t.Fatal(signErr)
			}
			return append(r.FillBytes(make([]byte, 32)), s.FillBytes(make([]byte, 32))...)
		})
		claims, err := VerifyJWT(token, "legacy-secret", "HS256", testJWKS(t, jwk), now)
		if err != nil || claims.Sub != "user-a" {
			t.Fatalf("claims = %#v, err = %v", claims, err)
		}
	})

	t.Run("Ed25519", func(t *testing.T) {
		publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		jwk := JWK{Kty: "OKP", Kid: "ed-1", Alg: "EdDSA", Crv: "Ed25519", X: base64.RawURLEncoding.EncodeToString(publicKey)}
		token := testSignedToken(t, map[string]any{"alg": "EdDSA", "kid": "ed-1"}, payload, func(message []byte) []byte {
			return ed25519.Sign(privateKey, message)
		})
		claims, err := VerifyJWT(token, "legacy-secret", "HS256", testJWKS(t, jwk), now)
		if err != nil || claims.Sub != "user-a" {
			t.Fatalf("claims = %#v, err = %v", claims, err)
		}
	})
}

func TestVerifyJWTWithoutRoleUsesAnon(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	token := testHMACToken(t, map[string]any{"alg": "HS256"}, map[string]any{
		"sub": "user-without-role",
		"exp": now.Unix() + 60,
	}, "legacy-secret", "HS256")
	claims, err := VerifyJWT(token, "legacy-secret", "HS256", nil, now)
	if err != nil {
		t.Fatal(err)
	}
	if claims.Role != "anon" {
		t.Fatalf("role = %q, want anon", claims.Role)
	}
}

func TestVerifyJWTSelectionAndClaimBoundaries(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)

	t.Run("HS unknown kid falls back to legacy secret", func(t *testing.T) {
		jwks := testJWKS(t, JWK{Kty: "oct", Kid: "other", Alg: "HS512", K: base64.RawURLEncoding.EncodeToString([]byte("other-secret"))})
		token := testHMACToken(t, map[string]any{"alg": "HS256", "kid": "missing"}, map[string]any{"exp": now.Unix() + 1}, "legacy", "HS256")
		if _, err := VerifyJWT(token, "legacy", "HS256", jwks, now); err != nil {
			t.Fatal(err)
		}
	})

	tests := []struct {
		name    string
		header  string
		payload string
		want    string
	}{
		{name: "expired", header: `{"alg":"HS256"}`, payload: `{"exp":1800000000}`, want: "expired"},
		{name: "not before", header: `{"alg":"HS256"}`, payload: `{"nbf":1800000001}`, want: "not active"},
		{name: "duplicate alg", header: `{"alg":"HS256","alg":"HS512"}`, payload: `{"exp":1800000060}`, want: "duplicate"},
		{name: "none", header: `{"alg":"none"}`, payload: `{"exp":1800000060}`, want: "algorithm"},
		{name: "invalid exp type", header: `{"alg":"HS256"}`, payload: `{"exp":"tomorrow"}`, want: "exp"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header := base64.RawURLEncoding.EncodeToString([]byte(tt.header))
			payload := base64.RawURLEncoding.EncodeToString([]byte(tt.payload))
			message := header + "." + payload
			token := message + "." + signWithAlgorithm(message, "legacy", "HS256")
			_, err := VerifyJWT(token, "legacy", "HS256", nil, now)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tt.want)) {
				t.Fatalf("error = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestParseBearerWithJWKSCompatibilityWrapper(t *testing.T) {
	token, err := MintRoleToken("secret", "service_role")
	if err != nil {
		t.Fatal(err)
	}
	claims, err := ParseBearer("Bearer "+token, "secret")
	if err != nil || !claims.IsServiceRole() {
		t.Fatalf("claims = %#v, err = %v", claims, err)
	}
	for _, header := range []string{"bearer " + token, "BEARER   " + token} {
		claims, err := ParseBearerWithJWKS(header, "secret", "HS256", nil)
		if err != nil || !claims.IsServiceRole() {
			t.Fatalf("native-compatible bearer header %q: claims = %#v, err = %v", header[:6], claims, err)
		}
	}
}

func testJWKS(t *testing.T, keys ...JWK) []byte {
	t.Helper()
	raw, err := json.Marshal(JWKSet{Keys: keys})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func testHMACToken(t *testing.T, header, payload map[string]any, secret, algorithm string) string {
	t.Helper()
	return testSignedToken(t, header, payload, func(message []byte) []byte {
		signature, err := base64.RawURLEncoding.DecodeString(signWithAlgorithm(string(message), secret, algorithm))
		if err != nil {
			t.Fatal(err)
		}
		return signature
	})
}

func testSignedToken(t *testing.T, header, payload map[string]any, signer func([]byte) []byte) string {
	t.Helper()
	headerBytes, err := json.Marshal(header)
	if err != nil {
		t.Fatal(err)
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	message := base64.RawURLEncoding.EncodeToString(headerBytes) + "." + base64.RawURLEncoding.EncodeToString(payloadBytes)
	return message + "." + base64.RawURLEncoding.EncodeToString(signer([]byte(message)))
}
