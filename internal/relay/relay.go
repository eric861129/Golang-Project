// Package relay implements the use cases behind the API: registering
// endpoints, publishing events, and inspecting and replaying deliveries.
package relay

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/safehttp"
	"github.com/eric861129/Golang-Project/webhook"
)

// Limits on user input.
const (
	MaxDescription    = 200
	MaxURLLength      = 2048
	MaxEventTypes     = 50
	MaxEventType      = 100
	MaxIdempotencyKey = 255
	MaxRatePerSecond  = 1000
	DefaultRate       = 50
	MaxPageSize       = 100
	DefaultPageSize   = 50
)

var eventTypePattern = regexp.MustCompile(`^[a-z0-9_]+(\.[a-z0-9_]+)*$`)

// Store is the persistence the use cases need.
type Store interface {
	InsertEndpoint(ctx context.Context, e domain.Endpoint) (domain.Endpoint, error)
	GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error)
	ListEndpoints(ctx context.Context) ([]domain.Endpoint, error)
	SetEndpointStatus(ctx context.Context, id uuid.UUID, status domain.EndpointStatus) (domain.Endpoint, error)

	// PublishEvent stores the event and one delivery per subscribed endpoint
	// in a single transaction.
	PublishEvent(ctx context.Context, e domain.Event, ttl time.Duration) (domain.PublishResult, error)
	GetEvent(ctx context.Context, id uuid.UUID) (domain.Event, error)

	ListDeliveries(ctx context.Context, f DeliveryFilter) ([]domain.Delivery, error)
	GetDelivery(ctx context.Context, id uuid.UUID) (domain.Delivery, []domain.Attempt, error)
	ReplayDelivery(ctx context.Context, id uuid.UUID, ttl time.Duration) error
}

// DeliveryFilter selects deliveries, newest first. Zero fields match all.
type DeliveryFilter struct {
	Status     domain.DeliveryStatus
	EventID    uuid.UUID
	EndpointID uuid.UUID
	Limit      int
	Before     *Cursor // only deliveries older than this position
}

// Cursor is a position in the delivery list.
type Cursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// Service runs the use cases.
type Service struct {
	store         Store
	wake          func()
	ttl           time.Duration
	allowInsecure bool
}

// NewService returns a Service. wake is called whenever new work is queued.
// ttl is how long a delivery may be retried. allowInsecure permits plain HTTP
// and private addresses as targets and is meant for local development.
func NewService(store Store, wake func(), ttl time.Duration, allowInsecure bool) *Service {
	return &Service{store: store, wake: wake, ttl: ttl, allowInsecure: allowInsecure}
}

// NewEndpoint is the input of CreateEndpoint.
type NewEndpoint struct {
	URL           string
	Description   string
	EventTypes    []string
	RatePerSecond int // 0 means DefaultRate
}

// CreateEndpoint registers a subscriber and generates its signing secret.
func (s *Service) CreateEndpoint(ctx context.Context, in NewEndpoint) (domain.Endpoint, error) {
	if in.RatePerSecond == 0 {
		in.RatePerSecond = DefaultRate
	}
	if err := s.validateEndpoint(in); err != nil {
		return domain.Endpoint{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.Endpoint{}, fmt.Errorf("generate endpoint id: %w", err)
	}
	return s.store.InsertEndpoint(ctx, domain.Endpoint{
		ID:            id,
		URL:           in.URL,
		Description:   in.Description,
		EventTypes:    append([]string{}, in.EventTypes...), // never nil: the column is NOT NULL
		Secret:        webhook.NewSecret(),
		RatePerSecond: in.RatePerSecond,
		Status:        domain.EndpointActive,
	})
}

func (s *Service) validateEndpoint(in NewEndpoint) error {
	var errs []error
	invalid := func(field, format string, args ...any) {
		errs = append(errs, &domain.ValidationError{Field: field, Message: fmt.Sprintf(format, args...)})
	}
	if len(in.URL) > MaxURLLength {
		invalid("url", "must be at most %d bytes", MaxURLLength)
	} else if err := safehttp.ValidateURL(in.URL, s.allowInsecure); err != nil {
		invalid("url", "%s", err)
	}
	if utf8.RuneCountInString(in.Description) > MaxDescription || strings.ContainsRune(in.Description, 0) {
		invalid("description", "must be at most %d characters without NUL", MaxDescription)
	}
	if len(in.EventTypes) > MaxEventTypes {
		invalid("event_types", "must have at most %d entries", MaxEventTypes)
	}
	for _, eventType := range in.EventTypes {
		if !validEventType(eventType) {
			invalid("event_types", "%q is not a valid event type", eventType)
		}
	}
	if in.RatePerSecond < 1 || in.RatePerSecond > MaxRatePerSecond {
		invalid("rate_per_second", "must be between 1 and %d", MaxRatePerSecond)
	}
	return errors.Join(errs...)
}

func validEventType(s string) bool {
	return len(s) <= MaxEventType && eventTypePattern.MatchString(s)
}

// Endpoint returns one endpoint.
func (s *Service) Endpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	return s.store.GetEndpoint(ctx, id)
}

// Endpoints returns all endpoints.
func (s *Service) Endpoints(ctx context.Context) ([]domain.Endpoint, error) {
	return s.store.ListEndpoints(ctx)
}

// SetEndpointStatus pauses or resumes an endpoint.
func (s *Service) SetEndpointStatus(ctx context.Context, id uuid.UUID, status domain.EndpointStatus) (domain.Endpoint, error) {
	endpoint, err := s.store.SetEndpointStatus(ctx, id, status)
	if err == nil && status == domain.EndpointActive {
		s.wake()
	}
	return endpoint, err
}

// NewEvent is the input of Publish.
type NewEvent struct {
	Type           string
	Payload        []byte
	IdempotencyKey string
}

// Publish stores an event and queues its deliveries. When it returns without
// an error, the event is durable and will be delivered at least once.
func (s *Service) Publish(ctx context.Context, in NewEvent) (domain.PublishResult, error) {
	if err := validateEvent(in); err != nil {
		return domain.PublishResult{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.PublishResult{}, fmt.Errorf("generate event id: %w", err)
	}
	result, err := s.store.PublishEvent(ctx, domain.Event{
		ID: id, Type: in.Type, Payload: in.Payload, IdempotencyKey: in.IdempotencyKey,
	}, s.ttl)
	if err != nil {
		return domain.PublishResult{}, err
	}
	if result.Deliveries > 0 && !result.Duplicate {
		s.wake()
	}
	return result, nil
}

func validateEvent(in NewEvent) error {
	var errs []error
	invalid := func(field, message string) {
		errs = append(errs, &domain.ValidationError{Field: field, Message: message})
	}
	if !validEventType(in.Type) {
		invalid("type", fmt.Sprintf("must be dot separated lower case words of at most %d characters, like invoice.paid", MaxEventType))
	}
	switch {
	case len(in.Payload) == 0 || string(in.Payload) == "null":
		invalid("payload", "is required")
	case !utf8.Valid(in.Payload): // encoding/json lets this through, PostgreSQL does not
		invalid("payload", "must be valid UTF-8")
	}
	if len(in.IdempotencyKey) > MaxIdempotencyKey || !utf8.ValidString(in.IdempotencyKey) {
		invalid("Idempotency-Key", fmt.Sprintf("must be at most %d bytes of UTF-8", MaxIdempotencyKey))
	}
	return errors.Join(errs...)
}

// Event returns one event.
func (s *Service) Event(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	return s.store.GetEvent(ctx, id)
}

// Deliveries returns one page and, when there are more, the next cursor.
func (s *Service) Deliveries(ctx context.Context, f DeliveryFilter) ([]domain.Delivery, *Cursor, error) {
	if f.Limit == 0 {
		f.Limit = DefaultPageSize
	}
	if f.Limit < 1 || f.Limit > MaxPageSize {
		return nil, nil, &domain.ValidationError{Field: "limit", Message: fmt.Sprintf("must be between 1 and %d", MaxPageSize)}
	}
	if f.Status != "" && !f.Status.Valid() {
		return nil, nil, &domain.ValidationError{Field: "status", Message: "is not a delivery status"}
	}
	pageSize := f.Limit
	f.Limit++ // one extra row tells whether another page exists
	deliveries, err := s.store.ListDeliveries(ctx, f)
	if err != nil {
		return nil, nil, err
	}
	if len(deliveries) <= pageSize {
		return deliveries, nil, nil
	}
	deliveries = deliveries[:pageSize]
	last := deliveries[pageSize-1]
	return deliveries, &Cursor{CreatedAt: last.CreatedAt, ID: last.ID}, nil
}

// Delivery returns one delivery with its attempts, oldest first.
func (s *Service) Delivery(ctx context.Context, id uuid.UUID) (domain.Delivery, []domain.Attempt, error) {
	return s.store.GetDelivery(ctx, id)
}

// Replay queues a finished delivery again with a fresh set of attempts.
func (s *Service) Replay(ctx context.Context, id uuid.UUID) error {
	if err := s.store.ReplayDelivery(ctx, id, s.ttl); err != nil {
		return err
	}
	s.wake()
	return nil
}
