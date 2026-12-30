// Package webhook signs and verifies webhook messages with the Standard
// Webhooks scheme (https://www.standardwebhooks.com).
//
// It is the only package in this module meant to be imported by other
// programs: a receiver needs nothing but [ParseSecret] and [Verify].
package webhook

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Header names defined by the Standard Webhooks specification.
const (
	HeaderID        = "Webhook-Id"
	HeaderTimestamp = "Webhook-Timestamp"
	HeaderSignature = "Webhook-Signature"
)

// DefaultTolerance is how far a message timestamp may drift from the
// receiver's clock before it is treated as a replay.
const DefaultTolerance = 5 * time.Minute

const (
	secretPrefix     = "whsec_"
	signatureVersion = "v1"
	secretBytes      = 32
	minSecretBytes   = 24
	maxSecretBytes   = 64
)

// Errors returned by [Verify] and [ParseSecret].
var (
	ErrInvalidSecret     = errors.New("webhook: invalid secret")
	ErrMissingHeader     = errors.New("webhook: missing signature headers")
	ErrInvalidTimestamp  = errors.New("webhook: invalid timestamp")
	ErrTimestampExpired  = errors.New("webhook: timestamp outside tolerance")
	ErrSignatureMismatch = errors.New("webhook: no matching signature")
)

// Secret is a signing key. Its String method is redacted so that a secret
// cannot reach a log by accident; call [Secret.Reveal] to get the real value.
type Secret struct {
	key []byte
}

// NewSecret returns a new random signing key.
func NewSecret() Secret {
	key := make([]byte, secretBytes)
	_, _ = rand.Read(key) // never fails: crypto/rand aborts the program instead
	return Secret{key: key}
}

// ParseSecret parses the "whsec_<base64>" form returned by [Secret.Reveal].
func ParseSecret(s string) (Secret, error) {
	encoded, ok := strings.CutPrefix(s, secretPrefix)
	if !ok {
		return Secret{}, fmt.Errorf("%w: missing %q prefix", ErrInvalidSecret, secretPrefix)
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return Secret{}, fmt.Errorf("%w: not base64", ErrInvalidSecret)
	}
	if len(key) < minSecretBytes || len(key) > maxSecretBytes {
		return Secret{}, fmt.Errorf("%w: key must be %d to %d bytes", ErrInvalidSecret, minSecretBytes, maxSecretBytes)
	}
	return Secret{key: key}, nil
}

// IsZero reports whether the secret holds no key.
func (s Secret) IsZero() bool { return len(s.key) == 0 }

// Reveal returns the secret in the form that is shared with the receiver.
func (s Secret) Reveal() string {
	return secretPrefix + base64.StdEncoding.EncodeToString(s.key)
}

// String implements fmt.Stringer without exposing the key.
func (s Secret) String() string { return secretPrefix + "[redacted]" }

// GoString implements fmt.GoStringer, which covers the %#v verb.
func (s Secret) GoString() string { return s.String() }

// Sign sets the three Standard Webhooks headers on h for the given body.
func Sign(h http.Header, secret Secret, id string, now time.Time, body []byte) {
	timestamp := strconv.FormatInt(now.Unix(), 10)
	sum := computeMAC(secret, id, timestamp, body)
	h.Set(HeaderID, id)
	h.Set(HeaderTimestamp, timestamp)
	h.Set(HeaderSignature, signatureVersion+","+base64.StdEncoding.EncodeToString(sum))
}

// Verify checks that body was signed with secret and that the message is
// recent. The signature header may carry several space separated signatures;
// one match is enough, which lets a sender rotate keys without downtime.
//
// body must be the exact bytes received, not a re-encoded copy.
func Verify(h http.Header, secret Secret, now time.Time, tolerance time.Duration, body []byte) error {
	id, timestamp, signatures := h.Get(HeaderID), h.Get(HeaderTimestamp), h.Get(HeaderSignature)
	if id == "" || timestamp == "" || signatures == "" {
		return ErrMissingHeader
	}
	if secret.IsZero() {
		return ErrInvalidSecret
	}

	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return ErrInvalidTimestamp
	}
	if now.Sub(time.Unix(seconds, 0)).Abs() > tolerance {
		return ErrTimestampExpired
	}

	want := computeMAC(secret, id, timestamp, body)
	for candidate := range strings.FieldsSeq(signatures) {
		version, encoded, ok := strings.Cut(candidate, ",")
		if !ok || version != signatureVersion {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			continue
		}
		if hmac.Equal(got, want) {
			return nil
		}
	}
	return ErrSignatureMismatch
}

func computeMAC(secret Secret, id, timestamp string, body []byte) []byte {
	mac := hmac.New(sha256.New, secret.key)
	mac.Write([]byte(id))
	mac.Write([]byte{'.'})
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return mac.Sum(nil)
}
