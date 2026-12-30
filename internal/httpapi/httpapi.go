// Package httpapi exposes the relay over HTTP. api/openapi.yaml describes it.
package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/relay"
)

// MaxBodyBytes limits request bodies, and with them event payloads.
const MaxBodyBytes = 256 << 10

// Service is what the API needs from the relay.
type Service interface {
	CreateEndpoint(ctx context.Context, in relay.NewEndpoint) (domain.Endpoint, error)
	Endpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error)
	Endpoints(ctx context.Context) ([]domain.Endpoint, error)
	SetEndpointStatus(ctx context.Context, id uuid.UUID, status domain.EndpointStatus) (domain.Endpoint, error)
	Publish(ctx context.Context, in relay.NewEvent) (domain.PublishResult, error)
	Event(ctx context.Context, id uuid.UUID) (domain.Event, error)
	Deliveries(ctx context.Context, f relay.DeliveryFilter) ([]domain.Delivery, *relay.Cursor, error)
	Delivery(ctx context.Context, id uuid.UUID) (domain.Delivery, []domain.Attempt, error)
	Replay(ctx context.Context, id uuid.UUID) error
}

// Observer receives one measurement per request.
type Observer interface {
	RequestFinished(route string, code int, duration time.Duration)
}

type api struct {
	svc Service
	log *slog.Logger
}

// New returns the API handler. Every route requires one of the API keys.
func New(svc Service, apiKeys []string, obs Observer, log *slog.Logger) http.Handler {
	a := &api{svc: svc, log: log}
	mux := http.NewServeMux()
	handle := func(pattern string, h func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			if err := h(w, r); err != nil {
				a.writeError(w, r, err)
			}
		})
	}
	handle("POST /v1/endpoints", a.createEndpoint)
	handle("GET /v1/endpoints", a.listEndpoints)
	handle("GET /v1/endpoints/{id}", a.getEndpoint)
	handle("POST /v1/endpoints/{id}/enable", a.setEndpointStatus(domain.EndpointActive))
	handle("POST /v1/endpoints/{id}/disable", a.setEndpointStatus(domain.EndpointDisabled))
	handle("POST /v1/events", a.publishEvent)
	handle("GET /v1/events/{id}", a.getEvent)
	handle("GET /v1/deliveries", a.listDeliveries)
	handle("GET /v1/deliveries/{id}", a.getDelivery)
	handle("POST /v1/deliveries/{id}/replay", a.replayDelivery)
	handle("/", func(http.ResponseWriter, *http.Request) error { return errNoRoute })

	// The outermost wrapper runs first. observe sits inside withRequestID
	// because the mux writes the matched pattern to the request it is given,
	// and only a wrapper that shares that request can read it back.
	var h http.Handler = mux
	h = a.authenticate(h, apiKeys)
	h = a.recoverPanics(h)
	h = a.observe(h, obs)
	return withRequestID(h)
}

type requestIDKey struct{}

const headerRequestID = "X-Request-Id"

func withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.NewString()
		w.Header().Set(headerRequestID, id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), requestIDKey{}, id)))
	})
}

func requestID(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

func (a *api) observe(next http.Handler, obs Observer) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		r.Body = http.MaxBytesReader(rec, r.Body, MaxBodyBytes)
		next.ServeHTTP(rec, r)

		route, duration := r.Pattern, time.Since(start)
		if route == "" {
			route = "none"
		}
		obs.RequestFinished(route, rec.code, duration)
		a.log.Info("request", "request_id", requestID(r.Context()),
			"method", r.Method, "route", route, "code", rec.code, "duration", duration)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the original writer.
func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (a *api) recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				a.log.Error("panic in handler", "request_id", requestID(r.Context()), "panic", v, "stack", string(debug.Stack()))
				writeProblem(w, r, http.StatusInternalServerError, "", nil)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// authenticate compares hashes, which have equal length, and always checks
// every key, so the response time tells nothing about the keys.
func (a *api) authenticate(next http.Handler, apiKeys []string) http.Handler {
	hashes := make([][sha256.Size]byte, len(apiKeys))
	for i, key := range apiKeys {
		hashes[i] = sha256.Sum256([]byte(key))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, hasToken := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		given, match := sha256.Sum256([]byte(token)), 0
		for _, hash := range hashes {
			match |= subtle.ConstantTimeCompare(given[:], hash[:])
		}
		if !hasToken || match != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeProblem(w, r, http.StatusUnauthorized, "A valid API key is required.", nil)
			return
		}
		next.ServeHTTP(w, r)
	})
}
