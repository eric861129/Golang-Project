// Package secretbox encrypts small values before they are stored.
package secretbox

import (
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
)

// KeySize is the required key length: AES-256.
const KeySize = 32

// ErrDecrypt is returned when a value cannot be authenticated. The cause is
// either a wrong key or a value that was changed or moved.
var ErrDecrypt = errors.New("secretbox: cannot decrypt value")

// Box seals and opens values with one key. It is safe for concurrent use.
type Box struct {
	aead cipher.AEAD
}

// New returns a Box for a 32 byte key.
func New(key []byte) (*Box, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("secretbox: key must be %d bytes, got %d", KeySize, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secretbox: %w", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("secretbox: %w", err)
	}
	return &Box{aead: aead}, nil
}

// Seal encrypts plaintext. owner is authenticated but not stored: the same
// value is needed to open the result, so a ciphertext copied onto another
// row does not decrypt there.
func (b *Box) Seal(plaintext, owner []byte) []byte {
	return b.aead.Seal(nil, nil, plaintext, owner) //nolint:gosec // this AEAD generates the nonce itself and requires nil here
}

// Open decrypts a value produced by Seal with the same owner.
func (b *Box) Open(ciphertext, owner []byte) ([]byte, error) {
	plaintext, err := b.aead.Open(nil, nil, ciphertext, owner)
	if err != nil {
		return nil, ErrDecrypt
	}
	return plaintext, nil
}
