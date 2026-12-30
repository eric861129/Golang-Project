package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/relay"
)

type endpointResponse struct {
	ID            uuid.UUID             `json:"id"`
	URL           string                `json:"url"`
	Description   string                `json:"description"`
	EventTypes    []string              `json:"event_types"`
	RatePerSecond int                   `json:"rate_per_second"`
	Status        domain.EndpointStatus `json:"status"`
	CreatedAt     time.Time             `json:"created_at"`
	Secret        string                `json:"secret,omitempty"` // only in the response to its creation
}

func newEndpointResponse(e domain.Endpoint) endpointResponse {
	return endpointResponse{
		ID: e.ID, URL: e.URL, Description: e.Description, EventTypes: e.EventTypes,
		RatePerSecond: e.RatePerSecond, Status: e.Status, CreatedAt: e.CreatedAt,
	}
}

func (a *api) createEndpoint(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		URL           string   `json:"url"`
		Description   string   `json:"description"`
		EventTypes    []string `json:"event_types"`
		RatePerSecond int      `json:"rate_per_second"`
	}
	if err := readJSON(r, &in); err != nil {
		return err
	}
	endpoint, err := a.svc.CreateEndpoint(r.Context(), relay.NewEndpoint(in))
	if err != nil {
		return err
	}
	out := newEndpointResponse(endpoint)
	out.Secret = endpoint.Secret.Reveal()
	w.Header().Set("Location", "/v1/endpoints/"+endpoint.ID.String())
	return writeJSON(w, http.StatusCreated, out)
}

func (a *api) listEndpoints(w http.ResponseWriter, r *http.Request) error {
	endpoints, err := a.svc.Endpoints(r.Context())
	if err != nil {
		return err
	}
	out := make([]endpointResponse, len(endpoints))
	for i, e := range endpoints {
		out[i] = newEndpointResponse(e)
	}
	return writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (a *api) getEndpoint(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	endpoint, err := a.svc.Endpoint(r.Context(), id)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, newEndpointResponse(endpoint))
}

func (a *api) setEndpointStatus(status domain.EndpointStatus) func(http.ResponseWriter, *http.Request) error {
	return func(w http.ResponseWriter, r *http.Request) error {
		id, err := pathID(r)
		if err != nil {
			return err
		}
		endpoint, err := a.svc.SetEndpointStatus(r.Context(), id, status)
		if err != nil {
			return err
		}
		return writeJSON(w, http.StatusOK, newEndpointResponse(endpoint))
	}
}

func (a *api) publishEvent(w http.ResponseWriter, r *http.Request) error {
	var in struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := readJSON(r, &in); err != nil {
		return err
	}
	result, err := a.svc.Publish(r.Context(), relay.NewEvent{
		Type: in.Type, Payload: in.Payload, IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/events/"+result.EventID.String())
	return writeJSON(w, http.StatusAccepted, struct {
		ID         uuid.UUID `json:"id"`
		Deliveries int       `json:"deliveries"`
		Duplicate  bool      `json:"duplicate"`
	}{result.EventID, result.Deliveries, result.Duplicate})
}

func (a *api) getEvent(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	event, err := a.svc.Event(r.Context(), id)
	if err != nil {
		return err
	}
	return writeJSON(w, http.StatusOK, struct {
		ID             uuid.UUID       `json:"id"`
		Type           string          `json:"type"`
		Payload        json.RawMessage `json:"payload"`
		IdempotencyKey string          `json:"idempotency_key,omitempty"`
		CreatedAt      time.Time       `json:"created_at"`
	}{event.ID, event.Type, event.Payload, event.IdempotencyKey, event.CreatedAt})
}

type deliveryResponse struct {
	ID             uuid.UUID             `json:"id"`
	EventID        uuid.UUID             `json:"event_id"`
	EndpointID     uuid.UUID             `json:"endpoint_id"`
	EventType      string                `json:"event_type"`
	Status         domain.DeliveryStatus `json:"status"`
	Attempts       int                   `json:"attempts"`
	NextAttemptAt  *time.Time            `json:"next_attempt_at,omitempty"` // only while pending
	LastStatusCode int                   `json:"last_status_code,omitempty"`
	LastError      string                `json:"last_error,omitempty"`
	CreatedAt      time.Time             `json:"created_at"`
	CompletedAt    *time.Time            `json:"completed_at,omitempty"`
}

func newDeliveryResponse(d domain.Delivery) deliveryResponse {
	out := deliveryResponse{
		ID: d.ID, EventID: d.EventID, EndpointID: d.EndpointID, EventType: d.EventType,
		Status: d.Status, Attempts: d.Attempts, LastStatusCode: d.LastStatusCode, LastError: d.LastError,
		CreatedAt: d.CreatedAt, CompletedAt: d.CompletedAt,
	}
	if d.Status == domain.StatusPending {
		out.NextAttemptAt = &d.NextAttemptAt
	}
	return out
}

func (a *api) listDeliveries(w http.ResponseWriter, r *http.Request) error {
	filter, err := parseDeliveryFilter(r)
	if err != nil {
		return err
	}
	deliveries, next, err := a.svc.Deliveries(r.Context(), filter)
	if err != nil {
		return err
	}
	out := struct {
		Data       []deliveryResponse `json:"data"`
		NextCursor string             `json:"next_cursor,omitempty"`
	}{Data: make([]deliveryResponse, len(deliveries))}
	for i, d := range deliveries {
		out.Data[i] = newDeliveryResponse(d)
	}
	if next != nil {
		out.NextCursor = encodeCursor(*next)
	}
	return writeJSON(w, http.StatusOK, out)
}

func (a *api) getDelivery(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	delivery, attempts, err := a.svc.Delivery(r.Context(), id)
	if err != nil {
		return err
	}
	type attemptResponse struct {
		Number          int       `json:"number"`
		StatusCode      int       `json:"status_code,omitempty"`
		Error           string    `json:"error,omitempty"`
		ResponseSnippet string    `json:"response_snippet,omitempty"`
		DurationMS      int64     `json:"duration_ms"`
		At              time.Time `json:"at"`
	}
	out := struct {
		deliveryResponse
		History []attemptResponse `json:"history"`
	}{newDeliveryResponse(delivery), make([]attemptResponse, len(attempts))}
	for i, at := range attempts {
		out.History[i] = attemptResponse{at.Number, at.StatusCode, at.Error, at.ResponseSnippet, at.Duration.Milliseconds(), at.At}
	}
	return writeJSON(w, http.StatusOK, out)
}

func (a *api) replayDelivery(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r)
	if err != nil {
		return err
	}
	if err := a.svc.Replay(r.Context(), id); err != nil {
		return err
	}
	w.WriteHeader(http.StatusAccepted)
	return nil
}

func parseDeliveryFilter(r *http.Request) (relay.DeliveryFilter, error) {
	query := r.URL.Query()
	filter := relay.DeliveryFilter{Status: domain.DeliveryStatus(query.Get("status"))}
	var errs []error
	invalid := func(field, message string) {
		errs = append(errs, &domain.ValidationError{Field: field, Message: message})
	}

	var err error
	if v := query.Get("event_id"); v != "" {
		if filter.EventID, err = uuid.Parse(v); err != nil {
			invalid("event_id", "must be a UUID")
		}
	}
	if v := query.Get("endpoint_id"); v != "" {
		if filter.EndpointID, err = uuid.Parse(v); err != nil {
			invalid("endpoint_id", "must be a UUID")
		}
	}
	if v := query.Get("limit"); v != "" {
		if filter.Limit, err = strconv.Atoi(v); err != nil || filter.Limit < 1 {
			invalid("limit", "must be a positive number")
		}
	}
	if v := query.Get("cursor"); v != "" {
		if filter.Before, err = decodeCursor(v); err != nil {
			invalid("cursor", "is not a cursor from this API")
		}
	}
	return filter, errors.Join(errs...)
}

// Cursors are opaque to clients, which keeps the sort key free to change.
func encodeCursor(c relay.Cursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID.String()))
}

func decodeCursor(s string) (*relay.Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return nil, err
	}
	at, id, _ := strings.Cut(string(raw), "|")
	createdAt, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return nil, err
	}
	parsed, err := uuid.Parse(id)
	if err != nil {
		return nil, err
	}
	return &relay.Cursor{CreatedAt: createdAt, ID: parsed}, nil
}

func pathID(r *http.Request) (uuid.UUID, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return uuid.UUID{}, domain.ErrNotFound // no resource has such an ID
	}
	return id, nil
}

// readJSON decodes one JSON value and rejects unknown fields, so that a typo
// in an optional field is an error instead of a silent default.
func readJSON(r *http.Request, into any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil {
		if _, err = decoder.Token(); errors.Is(err, io.EOF) {
			return nil
		}
		if err == nil {
			return &badRequest{"The body must hold a single JSON value."}
		}
	}
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return tooLarge
	}
	return &badRequest{"The body is not valid: " + err.Error()}
}

func writeJSON(w http.ResponseWriter, status int, body any) error {
	encoded, err := json.Marshal(body) // before the header, while a 500 is still possible
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(encoded, '\n'))
	return nil
}
