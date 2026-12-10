package auth

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/md5" // #nosec G501 -- required by OpenSSL EVP_BytesToKey compatibility.
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
)

var opensslSaltedPrefix = []byte("Salted__")

// EncryptOpenSSL reproduces CryptoJS.AES.encrypt(passphrase) and the native
// Storage auth crypto helper: AES-256-CBC, an eight-byte salt, PKCS#7 padding,
// and OpenSSL's base64-encoded "Salted__" envelope.
func EncryptOpenSSL(plaintext, passphrase string) (string, error) {
	salt := make([]byte, 8)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return "", fmt.Errorf("generate encryption salt: %w", err)
	}
	return encryptOpenSSLWithSalt(plaintext, passphrase, salt)
}

func encryptOpenSSLWithSalt(plaintext, passphrase string, salt []byte) (string, error) {
	if len(salt) != 8 {
		return "", errors.New("OpenSSL salt must be 8 bytes")
	}
	derived := evpBytesToKeyMD5([]byte(passphrase), salt)
	block, err := aes.NewCipher(derived[:32])
	if err != nil {
		return "", err
	}
	padded := pkcs7Pad([]byte(plaintext), aes.BlockSize)
	ciphertext := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, derived[32:48]).CryptBlocks(ciphertext, padded)
	envelope := make([]byte, 0, len(opensslSaltedPrefix)+len(salt)+len(ciphertext))
	envelope = append(envelope, opensslSaltedPrefix...)
	envelope = append(envelope, salt...)
	envelope = append(envelope, ciphertext...)
	return base64.StdEncoding.EncodeToString(envelope), nil
}

// DecryptOpenSSL decrypts ciphertext produced by CryptoJS.AES.encrypt or the
// native Storage helper. The passphrase is UTF-8 encoded exactly as Node does.
func DecryptOpenSSL(encoded, passphrase string) (string, error) {
	envelope, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("decode encrypted value: %w", err)
	}
	if len(envelope) < 16+aes.BlockSize || !bytes.Equal(envelope[:8], opensslSaltedPrefix) {
		return "", errors.New("invalid OpenSSL salted ciphertext")
	}
	ciphertext := envelope[16:]
	if len(ciphertext)%aes.BlockSize != 0 {
		return "", errors.New("invalid AES-CBC ciphertext length")
	}
	derived := evpBytesToKeyMD5([]byte(passphrase), envelope[8:16])
	block, err := aes.NewCipher(derived[:32])
	if err != nil {
		return "", err
	}
	plaintext := make([]byte, len(ciphertext))
	cipher.NewCBCDecrypter(block, derived[32:48]).CryptBlocks(plaintext, ciphertext)
	plaintext, err = pkcs7Unpad(plaintext, aes.BlockSize)
	if err != nil {
		return "", err
	}
	return string(plaintext), nil
}

// evpBytesToKeyMD5 follows the exact three-round derivation used by
// CryptoJS/OpenSSL for a 32-byte key plus 16-byte IV.
func evpBytesToKeyMD5(passphrase, salt []byte) []byte {
	passwordAndSalt := make([]byte, 0, len(passphrase)+len(salt))
	passwordAndSalt = append(passwordAndSalt, passphrase...)
	passwordAndSalt = append(passwordAndSalt, salt...)
	result := make([]byte, 0, 48)
	digestInput := passwordAndSalt
	for range 3 {
		digest := md5.Sum(digestInput) // #nosec G401 -- compatibility KDF, not password hashing.
		result = append(result, digest[:]...)
		digestInput = make([]byte, 0, len(digest)+len(passwordAndSalt))
		digestInput = append(digestInput, digest[:]...)
		digestInput = append(digestInput, passwordAndSalt...)
	}
	return result
}

func pkcs7Pad(value []byte, blockSize int) []byte {
	padding := blockSize - len(value)%blockSize
	return append(append([]byte(nil), value...), bytes.Repeat([]byte{byte(padding)}, padding)...)
}

func pkcs7Unpad(value []byte, blockSize int) ([]byte, error) {
	if len(value) == 0 || len(value)%blockSize != 0 {
		return nil, errors.New("invalid PKCS#7 padding")
	}
	padding := int(value[len(value)-1])
	if padding < 1 || padding > blockSize || padding > len(value) {
		return nil, errors.New("invalid PKCS#7 padding")
	}
	for _, current := range value[len(value)-padding:] {
		if int(current) != padding {
			return nil, errors.New("invalid PKCS#7 padding")
		}
	}
	return value[:len(value)-padding], nil
}
