package secretbox_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/eric861129/Golang-Project/internal/secretbox"
)

func newBox(t *testing.T, fill byte) *secretbox.Box {
	t.Helper()
	box, err := secretbox.New(bytes.Repeat([]byte{fill}, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	return box
}

func TestSealOpen(t *testing.T) {
	t.Parallel()
	box := newBox(t, 1)
	plaintext, owner := []byte("whsec_value"), []byte("endpoint-1")
	sealed := box.Seal(plaintext, owner)

	if bytes.Contains(sealed, plaintext) {
		t.Fatal("ciphertext contains the plaintext")
	}
	if bytes.Equal(sealed, box.Seal(plaintext, owner)) {
		t.Error("sealing twice gave the same ciphertext, so the nonce is reused")
	}
	got, err := box.Open(sealed, owner)
	if err != nil || !bytes.Equal(got, plaintext) {
		t.Fatalf("Open = %q, %v", got, err)
	}

	tampered := bytes.Clone(sealed)
	tampered[len(tampered)-1] ^= 1
	for name, open := range map[string]func() ([]byte, error){
		"another owner": func() ([]byte, error) { return box.Open(sealed, []byte("endpoint-2")) },
		"another key":   func() ([]byte, error) { return newBox(t, 2).Open(sealed, owner) },
		"tampered":      func() ([]byte, error) { return box.Open(tampered, owner) },
		"truncated":     func() ([]byte, error) { return box.Open(sealed[:4], owner) },
	} {
		if _, err := open(); !errors.Is(err, secretbox.ErrDecrypt) {
			t.Errorf("%s: err = %v, want ErrDecrypt", name, err)
		}
	}
}

func TestNewRejectsShortKey(t *testing.T) {
	t.Parallel()
	if _, err := secretbox.New([]byte("short")); err == nil {
		t.Error("New accepted a short key")
	}
}
