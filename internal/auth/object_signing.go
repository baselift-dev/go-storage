package auth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"fmt"
	"hash"
	"math/big"
	"strings"
)

const legacyURLSigningKIDPrefix = "storage-url-signing-key_"

type resolvedObjectSigningKey struct {
	secret    []byte
	ecdsa     *ecdsa.PrivateKey
	public    *ecdsa.PublicKey
	kid       string
	algorithm string
}

// GenerateES256ObjectSigningJWK creates the private P-256 JWK shape used by
// native Storage for an ES256 URL-signing key. The database-backed JWK manager
// assigns kid after persisting the encrypted private key.
func GenerateES256ObjectSigningJWK() (JWK, error) {
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return JWK{}, fmt.Errorf("generate ES256 URL signing JWK: %w", err)
	}
	return JWK{
		Kty: "EC",
		Alg: "ES256",
		Crv: "P-256",
		X:   encodeFixedJWKInteger(privateKey.X, 32),
		Y:   encodeFixedJWKInteger(privateKey.Y, 32),
		D:   encodeFixedJWKInteger(privateKey.D, 32),
	}, nil
}

// ObjectSigningKeyFromJWK converts an active URL-signing JWK into the key form
// used by signed object URLs. oct keys retain HS256/384/512 compatibility;
// asymmetric URL signing intentionally supports only ES256, matching native
// Storage's AUTH_URL_SIGNING_JWK_TYPE contract.
//
// An ES256 JWK without d is useful for verification but cannot mint tokens.
func ObjectSigningKeyFromJWK(jwk JWK) (ObjectSigningKey, error) {
	copy := jwk
	key := ObjectSigningKey{KID: jwk.Kid, Algorithm: jwk.Alg, JWK: &copy}
	resolved, err := resolveObjectSigningKey(key, false)
	if err != nil {
		return ObjectSigningKey{}, err
	}
	// Preserve the established ObjectSigningKey shape for symmetric callers and
	// avoid decoding an oct JWK on every signed-object request.
	if jwk.Kty == "oct" {
		return ObjectSigningKey{
			Secret: string(resolved.secret), KID: resolved.kid, Algorithm: resolved.algorithm,
		}, nil
	}
	return key, nil
}

func resolveObjectSigningKey(key ObjectSigningKey, requirePrivate bool) (resolvedObjectSigningKey, error) {
	algorithm := key.Algorithm
	kid := key.KID
	if key.JWK == nil {
		if algorithm == "" {
			algorithm = "HS256"
		}
		if !isHMACAlgorithm(algorithm) || key.Secret == "" {
			return resolvedObjectSigningKey{}, fmt.Errorf("invalid signing configuration")
		}
		return resolvedObjectSigningKey{
			secret: []byte(key.Secret), kid: kid, algorithm: algorithm,
		}, nil
	}

	jwk := *key.JWK
	if jwk.Alg != "" {
		if algorithm != "" && algorithm != jwk.Alg {
			return resolvedObjectSigningKey{}, fmt.Errorf("signing algorithm does not match JWK")
		}
		algorithm = jwk.Alg
	}
	if jwk.Kid != "" {
		if kid != "" && !urlSigningKIDsMatch(kid, jwk.Kid) {
			return resolvedObjectSigningKey{}, fmt.Errorf("signing key id does not match JWK")
		}
		kid = jwk.Kid
	}

	switch jwk.Kty {
	case "oct":
		if algorithm == "" {
			algorithm = "HS512"
		}
		if !isHMACAlgorithm(algorithm) || jwk.K == "" {
			return resolvedObjectSigningKey{}, fmt.Errorf("invalid HMAC signing JWK")
		}
		secret, err := decodeJWKBase64(jwk.K)
		if err != nil || len(secret) == 0 {
			return resolvedObjectSigningKey{}, fmt.Errorf("invalid HMAC signing JWK")
		}
		return resolvedObjectSigningKey{secret: secret, kid: kid, algorithm: algorithm}, nil
	case "EC":
		if algorithm != "ES256" {
			return resolvedObjectSigningKey{}, fmt.Errorf("invalid EC signing algorithm")
		}
		publicKey, _, err := ecdsaKeyFromJWK(jwk, algorithm)
		if err != nil {
			return resolvedObjectSigningKey{}, err
		}
		resolved := resolvedObjectSigningKey{public: publicKey, kid: kid, algorithm: algorithm}
		if jwk.D == "" {
			if requirePrivate {
				return resolvedObjectSigningKey{}, fmt.Errorf("ES256 signing JWK has no private key")
			}
			return resolved, nil
		}
		privateKey, err := ecdsaPrivateKeyFromJWK(jwk, publicKey)
		if err != nil {
			return resolvedObjectSigningKey{}, err
		}
		resolved.ecdsa = privateKey
		return resolved, nil
	default:
		return resolvedObjectSigningKey{}, fmt.Errorf("unsupported URL signing JWK type %q", jwk.Kty)
	}
}

func ecdsaPrivateKeyFromJWK(jwk JWK, publicKey *ecdsa.PublicKey) (*ecdsa.PrivateKey, error) {
	dBytes, err := decodeJWKBase64(jwk.D)
	if err != nil || len(dBytes) != 32 {
		return nil, fmt.Errorf("invalid ES256 signing JWK private key")
	}
	d := new(big.Int).SetBytes(dBytes)
	if d.Sign() <= 0 || d.Cmp(publicKey.Params().N) >= 0 {
		return nil, fmt.Errorf("invalid ES256 signing JWK private key")
	}
	x, y := publicKey.Curve.ScalarBaseMult(dBytes)
	if x.Cmp(publicKey.X) != 0 || y.Cmp(publicKey.Y) != 0 {
		return nil, fmt.Errorf("ES256 signing JWK public and private keys do not match")
	}
	return &ecdsa.PrivateKey{PublicKey: *publicKey, D: d}, nil
}

func signObjectTokenMessage(message []byte, key resolvedObjectSigningKey) ([]byte, error) {
	if isHMACAlgorithm(key.algorithm) {
		hashFunc := objectHMACHash(key.algorithm)
		if hashFunc == nil || len(key.secret) == 0 {
			return nil, fmt.Errorf("invalid signing configuration")
		}
		mac := hmac.New(hashFunc, key.secret)
		_, _ = mac.Write(message)
		return mac.Sum(nil), nil
	}
	if key.algorithm != "ES256" || key.ecdsa == nil {
		return nil, fmt.Errorf("invalid signing configuration")
	}
	digest := sha256.Sum256(message)
	r, s, err := ecdsa.Sign(rand.Reader, key.ecdsa, digest[:])
	if err != nil {
		return nil, fmt.Errorf("sign ES256 object token: %w", err)
	}
	signature := make([]byte, 64)
	r.FillBytes(signature[:32])
	s.FillBytes(signature[32:])
	return signature, nil
}

func verifyObjectTokenMessage(message, signature []byte, key resolvedObjectSigningKey) bool {
	if isHMACAlgorithm(key.algorithm) {
		hashFunc := objectHMACHash(key.algorithm)
		if hashFunc == nil || len(key.secret) == 0 {
			return false
		}
		mac := hmac.New(hashFunc, key.secret)
		_, _ = mac.Write(message)
		expected := mac.Sum(nil)
		return len(expected) == len(signature) && subtle.ConstantTimeCompare(expected, signature) == 1
	}
	if key.algorithm != "ES256" || key.public == nil || len(signature) != 64 {
		return false
	}
	digest := sha256.Sum256(message)
	r := new(big.Int).SetBytes(signature[:32])
	s := new(big.Int).SetBytes(signature[32:])
	return r.Sign() > 0 && s.Sign() > 0 && ecdsa.Verify(key.public, digest[:], r, s)
}

func objectHMACHash(algorithm string) func() hash.Hash {
	switch algorithm {
	case "HS256":
		return sha256.New
	case "HS384":
		return sha512.New384
	case "HS512":
		return sha512.New
	default:
		return nil
	}
}

func urlSigningKIDsMatch(left, right string) bool {
	return left == right || normalizeURLSigningKID(left) == normalizeURLSigningKID(right)
}

func normalizeURLSigningKID(kid string) string {
	return strings.TrimPrefix(kid, legacyURLSigningKIDPrefix)
}

func encodeFixedJWKInteger(value *big.Int, size int) string {
	encoded := make([]byte, size)
	value.FillBytes(encoded)
	return base64.RawURLEncoding.EncodeToString(encoded)
}
