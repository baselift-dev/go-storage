package auth

import "testing"

func TestOpenSSLCryptoJSCompatibilityVectors(t *testing.T) {
	const (
		passphrase    = "pässwörd🔐"
		plaintext     = "payload-with-unicode-åß∂ƒ 🚀"
		legacy        = "U2FsdGVkX19JcSpAtQJU9fvPXdI8x6Z+4ypCCnuXdgd/Zs58/g+VpYtZbrJxC/IXXfEQuzgK4qamUe5rFiuxsA=="
		deterministic = "U2FsdGVkX18AAQIDBAUGBygEQu5lvcWZgoqOtz6uMHKNaYgKr4hzXYxDM0EVHrks1kCp7vbFjcIAbNivFk4DzQ=="
	)
	for _, encoded := range []string{legacy, deterministic} {
		decrypted, err := DecryptOpenSSL(encoded, passphrase)
		if err != nil {
			t.Fatal(err)
		}
		if decrypted != plaintext {
			t.Fatalf("decrypted value = %q, want %q", decrypted, plaintext)
		}
	}
	encoded, err := encryptOpenSSLWithSalt(plaintext, passphrase, []byte{0, 1, 2, 3, 4, 5, 6, 7})
	if err != nil {
		t.Fatal(err)
	}
	if encoded != deterministic {
		t.Fatalf("fixed-salt ciphertext = %q, want native %q", encoded, deterministic)
	}
	roundTrip, err := DecryptOpenSSL(encoded, passphrase)
	if err != nil || roundTrip != plaintext {
		t.Fatalf("round trip = %q, %v", roundTrip, err)
	}
}

func TestOpenSSLDecryptRejectsMalformedCiphertext(t *testing.T) {
	for _, value := range []string{"", "not-base64", "U2FsdGVkX18="} {
		if _, err := DecryptOpenSSL(value, "key"); err == nil {
			t.Fatalf("accepted malformed ciphertext %q", value)
		}
	}
}
