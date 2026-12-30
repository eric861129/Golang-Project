// Package postgres stores endpoints, events and deliveries in PostgreSQL,
// and uses the deliveries table as the work queue.
//
// All scheduling uses the database clock. Callers pass durations, never
// points in time, so instances with drifting clocks still agree.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/relay"
	"github.com/eric861129/Golang-Project/internal/secretbox"
	"github.com/eric861129/Golang-Project/webhook"
)

// Store implements the persistence of the relay and dispatch packages.
type Store struct {
	pool *pgxpool.Pool
	box  *secretbox.Box
}

// NewStore returns a Store. box encrypts the signing secrets.
func NewStore(pool *pgxpool.Pool, box *secretbox.Box) *Store {
	return &Store{pool: pool, box: box}
}

// Ping checks the connection.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

const endpointColumns = `id, url, description, event_types, rate_per_second, status, created_at`

// scanEndpoint reads endpointColumns. The secret is left out on purpose:
// only Claim needs it.
func scanEndpoint(row pgx.CollectableRow) (domain.Endpoint, error) {
	var e domain.Endpoint
	err := row.Scan(&e.ID, &e.URL, &e.Description, &e.EventTypes, &e.RatePerSecond, &e.Status, &e.CreatedAt)
	return e, err
}

// InsertEndpoint stores a new endpoint and returns it with its creation time.
func (s *Store) InsertEndpoint(ctx context.Context, e domain.Endpoint) (domain.Endpoint, error) {
	sealed := s.box.Seal([]byte(e.Secret.Reveal()), e.ID[:])
	err := s.pool.QueryRow(ctx, `
		INSERT INTO endpoints (id, url, description, event_types, secret_ciphertext, rate_per_second, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING created_at`,
		e.ID, e.URL, e.Description, e.EventTypes, sealed, e.RatePerSecond, e.Status,
	).Scan(&e.CreatedAt)
	if err != nil {
		return domain.Endpoint{}, fmt.Errorf("insert endpoint: %w", err)
	}
	return e, nil
}

// GetEndpoint returns one endpoint without its secret.
func (s *Store) GetEndpoint(ctx context.Context, id uuid.UUID) (domain.Endpoint, error) {
	rows, _ := s.pool.Query(ctx, `SELECT `+endpointColumns+` FROM endpoints WHERE id = $1`, id)
	e, err := pgx.CollectExactlyOneRow(rows, scanEndpoint)
	return e, wrap("get endpoint", err)
}

// ListEndpoints returns all endpoints without their secrets, oldest first.
func (s *Store) ListEndpoints(ctx context.Context) ([]domain.Endpoint, error) {
	rows, _ := s.pool.Query(ctx, `SELECT `+endpointColumns+` FROM endpoints ORDER BY created_at, id`)
	list, err := pgx.CollectRows(rows, scanEndpoint)
	return list, wrap("list endpoints", err)
}

// SetEndpointStatus pauses or resumes an endpoint.
func (s *Store) SetEndpointStatus(ctx context.Context, id uuid.UUID, status domain.EndpointStatus) (domain.Endpoint, error) {
	rows, _ := s.pool.Query(ctx, `UPDATE endpoints SET status = $2 WHERE id = $1 RETURNING `+endpointColumns, id, status)
	e, err := pgx.CollectExactlyOneRow(rows, scanEndpoint)
	return e, wrap("set endpoint status", err)
}

// PublishEvent stores the event together with one delivery per subscribed
// endpoint. Both or neither are committed, so no crash can leave an accepted
// event without its deliveries.
func (s *Store) PublishEvent(ctx context.Context, e domain.Event, ttl time.Duration) (domain.PublishResult, error) {
	result := domain.PublishResult{EventID: e.ID}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// If another transaction is inserting the same key right now, this
		// statement waits for it, so exactly one of them wins.
		inserted, err := tx.Exec(ctx, `
			INSERT INTO events (id, type, payload, idempotency_key)
			VALUES ($1, $2, $3, NULLIF($4, ''))
			ON CONFLICT (idempotency_key) DO NOTHING`,
			e.ID, e.Type, e.Payload, e.IdempotencyKey)
		if err != nil {
			return fmt.Errorf("insert event: %w", err)
		}
		if inserted.RowsAffected() == 0 {
			result, err = findDuplicate(ctx, tx, e)
			return err
		}
		queued, err := tx.Exec(ctx, `
			INSERT INTO deliveries (event_id, endpoint_id, expires_at)
			SELECT $1, id, now() + make_interval(secs => $3)
			FROM endpoints
			WHERE status = 'active' AND (event_types = '{}' OR $2 = ANY (event_types))`,
			e.ID, e.Type, ttl.Seconds())
		if err != nil {
			return fmt.Errorf("queue deliveries: %w", err)
		}
		result.Deliveries = int(queued.RowsAffected())
		return nil
	})
	if err != nil {
		return domain.PublishResult{}, err
	}
	return result, nil
}

// findDuplicate returns the event that already holds e's idempotency key.
// Reusing a key for different content is a bug in the producer. Answering
// "accepted" would hide that the second event was dropped.
func findDuplicate(ctx context.Context, tx pgx.Tx, e domain.Event) (domain.PublishResult, error) {
	result := domain.PublishResult{Duplicate: true}
	var same bool
	err := tx.QueryRow(ctx, `
		SELECT id, type = $2 AND payload::text = $3,
		       (SELECT count(*) FROM deliveries WHERE event_id = events.id)
		FROM events WHERE idempotency_key = $1`,
		e.IdempotencyKey, e.Type, string(e.Payload),
	).Scan(&result.EventID, &same, &result.Deliveries)
	if err != nil {
		return domain.PublishResult{}, fmt.Errorf("find duplicate event: %w", err)
	}
	if !same {
		return domain.PublishResult{}, domain.ErrIdempotencyConflict
	}
	return result, nil
}

// GetEvent returns one event.
func (s *Store) GetEvent(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	var e domain.Event
	err := s.pool.QueryRow(ctx,
		`SELECT id, type, payload, coalesce(idempotency_key, ''), created_at FROM events WHERE id = $1`, id,
	).Scan(&e.ID, &e.Type, &e.Payload, &e.IdempotencyKey, &e.CreatedAt)
	return e, wrap("get event", err)
}

const selectDelivery = `
	SELECT d.id, d.event_id, d.endpoint_id, ev.type, d.status, d.attempts, d.next_attempt_at,
	       d.last_status_code, d.last_error, d.created_at, d.completed_at
	FROM deliveries d JOIN events ev ON ev.id = d.event_id `

func scanDelivery(row pgx.CollectableRow) (domain.Delivery, error) {
	var d domain.Delivery
	err := row.Scan(&d.ID, &d.EventID, &d.EndpointID, &d.EventType, &d.Status, &d.Attempts, &d.NextAttemptAt,
		&d.LastStatusCode, &d.LastError, &d.CreatedAt, &d.CompletedAt)
	return d, err
}

// ListDeliveries returns deliveries that match f, newest first.
func (s *Store) ListDeliveries(ctx context.Context, f relay.DeliveryFilter) ([]domain.Delivery, error) {
	var beforeTime *time.Time
	var beforeID *uuid.UUID
	if f.Before != nil {
		beforeTime, beforeID = &f.Before.CreatedAt, &f.Before.ID
	}
	rows, _ := s.pool.Query(ctx, selectDelivery+`
		WHERE ($1::text IS NULL OR d.status = $1)
		  AND ($2::uuid IS NULL OR d.event_id = $2)
		  AND ($3::uuid IS NULL OR d.endpoint_id = $3)
		  AND ($4::timestamptz IS NULL OR (d.created_at, d.id) < ($4, $5::uuid))
		ORDER BY d.created_at DESC, d.id DESC
		LIMIT $6`,
		nullable(string(f.Status)), nullable(f.EventID), nullable(f.EndpointID), beforeTime, beforeID, f.Limit)
	list, err := pgx.CollectRows(rows, scanDelivery)
	return list, wrap("list deliveries", err)
}

// GetDelivery returns a delivery and its attempts, oldest first.
func (s *Store) GetDelivery(ctx context.Context, id uuid.UUID) (domain.Delivery, []domain.Attempt, error) {
	rows, _ := s.pool.Query(ctx, selectDelivery+`WHERE d.id = $1`, id)
	delivery, err := pgx.CollectExactlyOneRow(rows, scanDelivery)
	if err != nil {
		return domain.Delivery{}, nil, wrap("get delivery", err)
	}
	rows, _ = s.pool.Query(ctx, `
		SELECT attempt, status_code, error, response_snippet, duration_ms, created_at
		FROM delivery_attempts WHERE delivery_id = $1 ORDER BY id`, id)
	attempts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Attempt, error) {
		var a domain.Attempt
		var ms int64
		err := row.Scan(&a.Number, &a.StatusCode, &a.Error, &a.ResponseSnippet, &ms, &a.At)
		a.Duration = time.Duration(ms) * time.Millisecond
		return a, err
	})
	if err != nil {
		return domain.Delivery{}, nil, wrap("list attempts", err)
	}
	return delivery, attempts, nil
}

// ReplayDelivery puts a finished delivery back into the queue.
func (s *Store) ReplayDelivery(ctx context.Context, id uuid.UUID, ttl time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'pending', attempts = 0, next_attempt_at = now(), completed_at = NULL,
		    expires_at = now() + make_interval(secs => $2)
		WHERE id = $1 AND status IN ('succeeded', 'dead')`, id, ttl.Seconds())
	if err != nil {
		return wrap("replay delivery", err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT FROM deliveries WHERE id = $1)`, id).Scan(&exists); err != nil {
		return wrap("replay delivery", err)
	}
	if !exists {
		return domain.ErrNotFound
	}
	return domain.ErrNotReplayable
}

// nullable maps the zero value of T to SQL NULL.
func nullable[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func wrap(action string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pgx.ErrNoRows):
		return domain.ErrNotFound
	default:
		return fmt.Errorf("%s: %w", action, err)
	}
}

func (s *Store) openSecret(endpoint uuid.UUID, ciphertext []byte) (webhook.Secret, error) {
	plaintext, err := s.box.Open(ciphertext, endpoint[:])
	if err != nil {
		return webhook.Secret{}, err
	}
	return webhook.ParseSecret(string(plaintext))
}
