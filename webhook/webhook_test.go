package webhook_test

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/eric861129/Golang-Project/webhook"
)

// The vector published with the Standard Webhooks reference libraries. The
// expected signature was also computed independently with Node's crypto module.
const (
	vectorSecret    = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	vectorID        = "msg_p5jXN8AQM9LWM0D4loKWxJek"
	vectorTime      = 1614265330
	vectorBody      = `{"test": 2432232314}`
	vectorSignature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
)

func mustSecret(t testing.TB, s string) webhook.Secret {
	t.Helper()
	secret, err := webhook.ParseSecret(s)
	if err != nil {
		t.Fatalf("ParseSecret: %v", err)
	}
	return secret
}

func TestSignMatchesStandardWebhooksVector(t *testing.T) {
	t.Parallel()
	h := http.Header{}
	webhook.Sign(h, mustSecret(t, vectorSecret), vectorID, time.Unix(vectorTime, 0), []byte(vectorBody))
	if got := h.Get(webhook.HeaderSignature); got != vectorSignature {
		t.Errorf("signature = %q, want %q", got, vectorSignature)
	}
}

func TestVerify(t *testing.T) {
	t.Parallel()
	now := time.Unix(vectorTime, 0)

	tests := []struct {
		name   string
		mutate func(h http.Header)
		body   string
		now    time.Time
		want   error
	}{
		{name: "valid", now: now},
		{name: "valid at edge of tolerance", now: now.Add(webhook.DefaultTolerance)},
		{name: "too old", now: now.Add(webhook.DefaultTolerance + time.Second), want: webhook.ErrTimestampExpired},
		{name: "from the future", now: now.Add(-webhook.DefaultTolerance - time.Second), want: webhook.ErrTimestampExpired},
		{name: "tampered body", now: now, body: `{"test": 1}`, want: webhook.ErrSignatureMismatch},
		{
			name: "tampered id", now: now, want: webhook.ErrSignatureMismatch,
			mutate: func(h http.Header) { h.Set(webhook.HeaderID, "msg_other") },
		},
		{
			name: "missing signature", now: now, want: webhook.ErrMissingHeader,
			mutate: func(h http.Header) { h.Del(webhook.HeaderSignature) },
		},
		{
			name: "timestamp is not a number", now: now, want: webhook.ErrInvalidTimestamp,
			mutate: func(h http.Header) { h.Set(webhook.HeaderTimestamp, "yesterday") },
		},
		{
			name: "one valid signature among several", now: now,
			mutate: func(h http.Header) {
				h.Set(webhook.HeaderSignature, "v1,AAAA v2,ignored garbage "+vectorSignature)
			},
		},
		{
			name: "right signature under an unknown version", now: now, want: webhook.ErrSignatureMismatch,
			mutate: func(h http.Header) {
				h.Set(webhook.HeaderSignature, strings.Replace(vectorSignature, "v1,", "v9,", 1))
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			secret := mustSecret(t, vectorSecret)
			h := http.Header{}
			webhook.Sign(h, secret, vectorID, now, []byte(vectorBody))
			if tt.mutate != nil {
				tt.mutate(h)
			}
			body := vectorBody
			if tt.body != "" {
				body = tt.body
			}
			err := webhook.Verify(h, secret, tt.now, webhook.DefaultTolerance, []byte(body))
			if !errors.Is(err, tt.want) {
				t.Errorf("Verify = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestVerifyRejectsZeroSecret(t *testing.T) {
	t.Parallel()
	now := time.Unix(vectorTime, 0)
	h := http.Header{}
	webhook.Sign(h, webhook.Secret{}, vectorID, now, []byte(vectorBody))
	if err := webhook.Verify(h, webhook.Secret{}, now, time.Minute, []byte(vectorBody)); !errors.Is(err, webhook.ErrInvalidSecret) {
		t.Errorf("Verify = %v, want ErrInvalidSecret", err)
	}
}

func TestParseSecret(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{"", "whsec_", "whsec_!!!", "whsec_c2hvcnQ=", "MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"} {
		if _, err := webhook.ParseSecret(bad); !errors.Is(err, webhook.ErrInvalidSecret) {
			t.Errorf("ParseSecret(%q) = %v, want ErrInvalidSecret", bad, err)
		}
	}
	secret := webhook.NewSecret()
	if got := mustSecret(t, secret.Reveal()); got.Reveal() != secret.Reveal() {
		t.Error("secret did not survive a Reveal/ParseSecret round trip")
	}
}

func TestSecretIsRedactedWhenFormatted(t *testing.T) {
	t.Parallel()
	secret := webhook.NewSecret()
	key := strings.TrimPrefix(secret.Reveal(), "whsec_")
	for _, format := range []string{"%v", "%+v", "%#v", "%s"} {
		if out := fmt.Sprintf(format, secret); strings.Contains(out, key) {
			t.Errorf("format %s leaks the key: %s", format, out)
		}
	}
}

func FuzzVerifyNeverAcceptsForgedInput(f *testing.F) {
	f.Add("id", "1614265330", "v1,AAAA", []byte("{}"))
	f.Add("", "", "", []byte(nil))
	f.Add("a.b", "-1", "v1, ,,,", []byte("\x00"))
	secret := webhook.NewSecret()
	f.Fuzz(func(t *testing.T, id, timestamp, signature string, body []byte) {
		h := http.Header{}
		h.Set(webhook.HeaderID, id)
		h.Set(webhook.HeaderTimestamp, timestamp)
		h.Set(webhook.HeaderSignature, signature)
		if err := webhook.Verify(h, secret, time.Unix(vectorTime, 0), webhook.DefaultTolerance, body); err == nil {
			t.Fatal("accepted a message that was never signed")
		}
	})
}
