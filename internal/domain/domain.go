// Package domain holds the business rules of the relay: what an endpoint, an
// event and a delivery are, and how a delivery moves between states. It does
// no I/O and imports no other internal package.
package domain

import (
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/webhook"
)

// Errors that callers are expected to branch on.
var (
	ErrNotFound            = errors.New("not found")
	ErrIdempotencyConflict = errors.New("idempotency key was already used with a different event")
	ErrNotReplayable       = errors.New("only succeeded or dead deliveries can be replayed")
	// ErrLeaseLost means another worker claimed the delivery after this
	// worker's lease ran out. The late result must be dropped.
	ErrLeaseLost = errors.New("delivery lease lost")
)

// ValidationError describes one invalid input field.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string { return e.Field + ": " + e.Message }

// EndpointStatus says whether an endpoint receives deliveries.
type EndpointStatus string

// Endpoint states. Disabling an endpoint pauses its queued deliveries.
const (
	EndpointActive   EndpointStatus = "active"
	EndpointDisabled EndpointStatus = "disabled"
)

// Endpoint is a subscriber URL.
type Endpoint struct {
	ID            uuid.UUID
	URL           string
	Description   string
	EventTypes    []string // empty means every type
	Secret        webhook.Secret
	RatePerSecond int
	Status        EndpointStatus
	CreatedAt     time.Time
}

// Event is an immutable fact published by a producer.
type Event struct {
	ID             uuid.UUID
	Type           string
	Payload        []byte // the exact bytes received, because they are signed
	IdempotencyKey string // empty means none
	CreatedAt      time.Time
}

// PublishResult is the outcome of storing an event.
type PublishResult struct {
	EventID    uuid.UUID
	Deliveries int
	Duplicate  bool // the idempotency key matched an earlier, identical event
}

// DeliveryStatus is a state of the delivery state machine.
type DeliveryStatus string

// Delivery states.
//
//	pending -> delivering -> succeeded
//	   ^           |-------> dead ----+
//	   |           v                  |
//	   +--- retry or defer            |
//	   +------------ replay ----------+
const (
	StatusPending    DeliveryStatus = "pending"
	StatusDelivering DeliveryStatus = "delivering"
	StatusSucceeded  DeliveryStatus = "succeeded"
	StatusDead       DeliveryStatus = "dead"
)

// Valid reports whether s is a known state.
func (s DeliveryStatus) Valid() bool {
	return slices.Contains([]DeliveryStatus{StatusPending, StatusDelivering, StatusSucceeded, StatusDead}, s)
}

// Delivery is one event on its way to one endpoint.
type Delivery struct {
	ID             uuid.UUID
	EventID        uuid.UUID
	EndpointID     uuid.UUID
	EventType      string
	Status         DeliveryStatus
	Attempts       int
	NextAttemptAt  time.Time
	LastStatusCode int
	LastError      string
	CreatedAt      time.Time
	CompletedAt    *time.Time
}

// Attempt is the stored record of one HTTP request.
type Attempt struct {
	Number          int
	StatusCode      int
	Error           string
	ResponseSnippet string
	Duration        time.Duration
	At              time.Time
}

// ClaimRequest asks for due deliveries that can be attempted right away.
type ClaimRequest struct {
	Limit int // in total
	// PerEndpoint limits the claims for one endpoint. Capacity overrides it for
	// endpoints that can take fewer. Without these limits, the backlog of one
	// endpoint would fill every claim and hide the work of all others.
	PerEndpoint int
	Capacity    map[uuid.UUID]int
	Lease       time.Duration
}

// Claim is a worker's temporary, exclusive right to attempt a delivery.
type Claim struct {
	DeliveryID uuid.UUID
	// Seq grows with every claim of the same delivery and works as a fencing
	// token: a result is accepted only while its Seq is still the latest.
	Seq           int64
	Attempts      int // attempts already recorded before this one
	Expired       bool
	EventID       uuid.UUID
	EventType     string
	Payload       []byte
	EndpointID    uuid.UUID
	URL           string
	Secret        webhook.Secret
	RatePerSecond int
}
