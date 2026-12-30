package httpapi_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/httpapi"
	"github.com/eric861129/Golang-Project/internal/relay"
)

const apiKey = "test-key-0123456789"

// stubService answers Publish and Endpoint. The embedded nil interface makes
// any other call panic, which also gives the recovery test something to do.
type stubService struct {
	httpapi.Service
	err error
}

func (s stubService) Publish(context.Context, relay.NewEvent) (domain.PublishResult, error) {
	return domain.PublishResult{EventID: uuid.New(), Deliveries: 2}, s.err
}

type recorder struct {
	route string
	code  int
}

func (r *recorder) RequestFinished(route string, code int, _ time.Duration) {
	r.route, r.code = route, code
}

func call(t *testing.T, svc httpapi.Service, method, path, key, body string) (*httptest.ResponseRecorder, *recorder) {
	t.Helper()
	obs := &recorder{}
	handler := httpapi.New(svc, []string{"another-key-0123456789", apiKey}, obs, slog.New(slog.DiscardHandler))
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set("Authorization", key)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec, obs
}

func TestAuthentication(t *testing.T) {
	t.Parallel()
	for key, want := range map[string]int{
		"Bearer " + apiKey:       http.StatusAccepted,
		"":                       http.StatusUnauthorized,
		"Bearer ":                http.StatusUnauthorized,
		"Bearer wrong":           http.StatusUnauthorized,
		"Bearer " + apiKey + "x": http.StatusUnauthorized,
		"Bearer " + apiKey[:10]:  http.StatusUnauthorized,
		apiKey:                   http.StatusUnauthorized, // no scheme
		"Basic " + apiKey:        http.StatusUnauthorized,
	} {
		rec, _ := call(t, stubService{}, http.MethodPost, "/v1/events", key, `{"type":"a","payload":1}`)
		if rec.Code != want {
			t.Errorf("Authorization %q: status %d, want %d", key, rec.Code, want)
		}
	}
}

func TestErrorsBecomeProblems(t *testing.T) {
	t.Parallel()
	const valid = `{"type":"a","payload":1}`
	invalid := errors.Join(
		&domain.ValidationError{Field: "type", Message: "bad"},
		&domain.ValidationError{Field: "payload", Message: "bad"},
	)
	tests := []struct {
		name, method, path, body string
		err                      error
		want, wantFields         int
	}{
		{name: "accepted", body: valid, want: 202},
		{name: "validation", body: valid, err: invalid, want: 422, wantFields: 2},
		{name: "idempotency conflict", body: valid, err: domain.ErrIdempotencyConflict, want: 409},
		{name: "unexpected error", body: valid, err: errors.New("password=hunter2"), want: 500},
		{name: "malformed JSON", body: `{"type":`, want: 400},
		{name: "empty body", body: ``, want: 400},
		{name: "unknown field", body: `{"tpye":"a"}`, want: 400},
		{name: "trailing data", body: valid + valid, want: 400},
		{name: "too large", body: `{"type":"` + strings.Repeat("a", httpapi.MaxBodyBytes) + `"}`, want: 413},
		{name: "unknown route", method: http.MethodGet, path: "/v2/events", want: 404},
		{name: "malformed id", method: http.MethodGet, path: "/v1/events/42", want: 404},
		{name: "bad query", method: http.MethodGet, path: "/v1/deliveries?limit=x&cursor=x&event_id=x", want: 422, wantFields: 3},
		{name: "panic", method: http.MethodGet, path: "/v1/endpoints", want: 500},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			method, path := tt.method, tt.path
			if path == "" {
				method, path = http.MethodPost, "/v1/events"
			}
			rec, obs := call(t, stubService{err: tt.err}, method, path, "Bearer "+apiKey, tt.body)
			if rec.Code != tt.want || obs.code != tt.want {
				t.Fatalf("status %d (observed %d), want %d: %s", rec.Code, obs.code, tt.want, rec.Body)
			}
			if tt.want < 400 {
				return
			}
			if strings.Contains(rec.Body.String(), "hunter2") {
				t.Error("the response leaks an internal error")
			}
			var problem struct {
				Status    int
				RequestID string `json:"request_id"`
				Errors    []struct{ Field string }
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
				t.Fatalf("body is not JSON: %s", rec.Body)
			}
			if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
				t.Errorf("Content-Type = %q", got)
			}
			if problem.Status != tt.want || problem.RequestID != rec.Header().Get("X-Request-Id") || problem.RequestID == "" {
				t.Errorf("problem = %+v", problem)
			}
			if len(problem.Errors) != tt.wantFields {
				t.Errorf("%d field errors, want %d: %s", len(problem.Errors), tt.wantFields, rec.Body)
			}
		})
	}
}

// Metrics are labelled by route. A label per path would never stop growing.
func TestObserverSeesThePatternNotThePath(t *testing.T) {
	t.Parallel()
	_, obs := call(t, stubService{}, http.MethodGet, "/v1/events/42", "Bearer "+apiKey, "")
	if obs.route != "GET /v1/events/{id}" {
		t.Errorf("route = %q", obs.route)
	}
}
