package httpsender_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/httpsender"
	"github.com/eric861129/Golang-Project/internal/safehttp"
	"github.com/eric861129/Golang-Project/webhook"
)

func newClaim(url string) domain.Claim {
	return domain.Claim{
		DeliveryID: uuid.New(), EventID: uuid.New(), EndpointID: uuid.New(),
		EventType: "invoice.paid", Payload: []byte(`{"n": 1.0}`), URL: url, Secret: webhook.NewSecret(),
	}
}

func TestSendSignsTheExactPayload(t *testing.T) {
	t.Parallel()
	var gotHeader http.Header
	var gotBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		gotBody, _ = io.ReadAll(r.Body)
	}))
	defer server.Close()

	c := newClaim(server.URL)
	outcome := httpsender.New(safehttp.NewClient(true)).Send(t.Context(), c)

	if outcome.Kind != domain.OutcomeSuccess || outcome.StatusCode != http.StatusOK {
		t.Fatalf("outcome = %+v", outcome)
	}
	if string(gotBody) != string(c.Payload) {
		t.Errorf("body = %s, want %s", gotBody, c.Payload)
	}
	if err := webhook.Verify(gotHeader, c.Secret, time.Now(), time.Minute, gotBody); err != nil {
		t.Errorf("signature does not verify: %v", err)
	}
	if got := gotHeader.Get(webhook.HeaderID); got != c.EventID.String() {
		t.Errorf("message id = %q, want the event id", got)
	}
}

func TestSendClassifiesResponses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		status     int
		retryAfter string
		want       domain.OutcomeKind
		wantDelay  time.Duration
	}{
		{status: 200, want: domain.OutcomeSuccess},
		{status: 204, want: domain.OutcomeSuccess},
		{status: 302, want: domain.OutcomeRetryable},
		{status: 400, want: domain.OutcomeRetryable},
		{status: 410, want: domain.OutcomePermanent},
		{status: 429, retryAfter: "30", want: domain.OutcomeThrottled, wantDelay: 30 * time.Second},
		{status: 503, retryAfter: "5", want: domain.OutcomeRetryable, wantDelay: 5 * time.Second},
		{status: 503, retryAfter: "-5", want: domain.OutcomeRetryable},
		{status: 503, retryAfter: "soon", want: domain.OutcomeRetryable},
		{status: 503, retryAfter: "Mon, 01 Jan 2001 00:00:00 GMT", want: domain.OutcomeRetryable},
	}
	for _, tt := range tests {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if tt.retryAfter != "" {
				w.Header().Set("Retry-After", tt.retryAfter)
			}
			w.WriteHeader(tt.status)
		}))
		got := httpsender.New(safehttp.NewClient(true)).Send(t.Context(), newClaim(server.URL))
		server.Close()
		if got.Kind != tt.want || got.StatusCode != tt.status || got.RetryAfter != tt.wantDelay {
			t.Errorf("%d (Retry-After %q): got %+v, want kind %s delay %v", tt.status, tt.retryAfter, got, tt.want, tt.wantDelay)
		}
	}
}

func TestSendFailuresWithoutAResponse(t *testing.T) {
	t.Parallel()
	stuck := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // lets the server notice the disconnect
		<-r.Context().Done()
	}))
	defer stuck.Close()

	t.Run("timeout is retryable and does not leak the URL", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		got := httpsender.New(safehttp.NewClient(true)).Send(ctx, newClaim(stuck.URL+"/?token=hunter2"))
		if got.Kind != domain.OutcomeRetryable || got.Error == "" || got.StatusCode != 0 {
			t.Errorf("outcome = %+v", got)
		}
		if strings.Contains(got.Error, "hunter2") {
			t.Errorf("error leaks the query string: %s", got.Error)
		}
	})
	t.Run("blocked address is permanent", func(t *testing.T) {
		got := httpsender.New(safehttp.NewClient(false)).Send(t.Context(), newClaim(stuck.URL))
		if got.Kind != domain.OutcomePermanent {
			t.Errorf("outcome = %+v", got)
		}
	})
	t.Run("missing secret sends nothing", func(t *testing.T) {
		c := newClaim("http://192.0.2.1/")
		c.Secret = webhook.Secret{}
		if got := httpsender.New(safehttp.NewClient(true)).Send(t.Context(), c); got.Kind != domain.OutcomeRetryable {
			t.Errorf("outcome = %+v", got)
		}
	})
}

// A receiver controls the response body, and it ends up in a database column.
func TestSendMakesResponseSnippetStorable(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("bad\x00\xff" + strings.Repeat("x", 1<<20)))
	}))
	defer server.Close()

	got := httpsender.New(safehttp.NewClient(true)).Send(t.Context(), newClaim(server.URL)).ResponseSnippet
	if !utf8.ValidString(got) || strings.Contains(got, "\x00") {
		t.Errorf("snippet is not storable: %q", got[:10])
	}
	if !strings.HasPrefix(got, "bad") || len(got) > 2<<10 {
		t.Errorf("snippet has %d bytes and starts with %q", len(got), got[:3])
	}
}
