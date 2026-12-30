// Package httpsender turns a claimed delivery into a signed HTTP request and
// classifies the response.
package httpsender

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/safehttp"
	"github.com/eric861129/Golang-Project/webhook"
)

const (
	userAgent       = "Hookrelay/1"
	headerEventType = "Hookrelay-Event-Type"
	headerDelivery  = "Hookrelay-Delivery-Id"

	snippetBytes = 1 << 10
	// Reading a little of the body lets the connection be reused. Reading
	// all of it would let a receiver keep a worker busy.
	maxDrainBytes = 32 << 10
)

// Sender sends deliveries with an HTTP client.
type Sender struct {
	client *http.Client
}

// New returns a Sender. Use a client from safehttp: the URLs are untrusted.
func New(client *http.Client) *Sender { return &Sender{client: client} }

// Send performs one attempt. ctx limits its duration.
func (s *Sender) Send(ctx context.Context, c domain.Claim) domain.Outcome {
	start := time.Now()
	outcome := s.send(ctx, c, start)
	outcome.Duration = time.Since(start)
	return outcome
}

func (s *Sender) send(ctx context.Context, c domain.Claim, now time.Time) domain.Outcome {
	if c.Secret.IsZero() {
		// An unsigned message must never leave. The cause is a wrong
		// encryption key, which an operator can fix, so keep retrying.
		return domain.Outcome{Kind: domain.OutcomeRetryable, Error: "signing secret is unavailable"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(c.Payload))
	if err != nil {
		return domain.Outcome{Kind: domain.OutcomePermanent, Error: "cannot build request"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set(headerEventType, c.EventType)
	req.Header.Set(headerDelivery, c.DeliveryID.String())
	// The event ID stays the same across retries, so that receivers can use
	// it to recognise duplicates.
	webhook.Sign(req.Header, c.Secret, c.EventID.String(), now, c.Payload)

	resp, err := s.client.Do(req)
	if err != nil {
		return transportFailure(err)
	}
	defer func() { _ = resp.Body.Close() }()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, snippetBytes))
	_, _ = io.CopyN(io.Discard, resp.Body, maxDrainBytes)

	outcome := classify(resp.StatusCode)
	outcome.StatusCode = resp.StatusCode
	outcome.ResponseSnippet = storable(string(snippet))
	outcome.RetryAfter = retryAfter(resp.Header.Get("Retry-After"), now)
	return outcome
}

func transportFailure(err error) domain.Outcome {
	// url.Error repeats the URL, and a URL may carry a token in its query.
	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		err = urlErr.Err
	}
	kind := domain.OutcomeRetryable
	if errors.Is(err, safehttp.ErrBlockedAddress) {
		kind = domain.OutcomePermanent
	}
	return domain.Outcome{Kind: kind, Error: storable(err.Error())}
}

// classify maps a status code to an outcome. Most client errors are retried
// on purpose: a 401 or a 404 is usually a bad deployment on the receiving
// side, and someone will fix it.
func classify(status int) domain.Outcome {
	switch {
	case status >= 200 && status <= 299:
		return domain.Outcome{Kind: domain.OutcomeSuccess}
	case status == http.StatusTooManyRequests:
		return domain.Outcome{Kind: domain.OutcomeThrottled, Error: "endpoint asked to slow down"}
	case status == http.StatusGone:
		return domain.Outcome{Kind: domain.OutcomePermanent, Error: "endpoint is gone"}
	case status >= 300 && status <= 399:
		return domain.Outcome{Kind: domain.OutcomeRetryable, Error: "redirects are not followed"}
	default:
		return domain.Outcome{Kind: domain.OutcomeRetryable, Error: fmt.Sprintf("endpoint returned %d", status)}
	}
}

// retryAfter parses both forms of the header: seconds and an HTTP date.
func retryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(value, 10, 32); err == nil {
		return max(0, time.Duration(seconds)*time.Second)
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(0, at.Sub(now))
	}
	return 0
}

// storable makes remote input safe for a PostgreSQL text column, which
// accepts neither invalid UTF-8 nor NUL.
func storable(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}
