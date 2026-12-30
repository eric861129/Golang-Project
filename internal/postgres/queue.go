package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/eric861129/Golang-Project/internal/domain"
)

// Claim leases due deliveries of active endpoints, oldest first.
//
// The subquery runs once per endpoint and reads at most as many rows as that
// endpoint can take. The cost depends on the number of endpoints and not on
// the size of the backlog, and a long backlog cannot starve other endpoints.
//
// SKIP LOCKED lets any number of workers call this at once: each one steps
// over rows that another worker is claiming instead of waiting for them.
// Moving next_attempt_at to the end of the lease hides the rows from others
// and also brings them back if this process dies, without a cleanup job.
func (s *Store) Claim(ctx context.Context, r domain.ClaimRequest) ([]domain.Claim, error) {
	endpoints, capacities := make([]uuid.UUID, 0, len(r.Capacity)), make([]int, 0, len(r.Capacity))
	for endpoint, n := range r.Capacity {
		endpoints, capacities = append(endpoints, endpoint), append(capacities, n)
	}
	rows, _ := s.pool.Query(ctx, `
		WITH due AS (
			SELECT q.id
			FROM endpoints e
			LEFT JOIN unnest($3::uuid[], $4::int[]) AS c (endpoint_id, capacity) ON c.endpoint_id = e.id
			CROSS JOIN LATERAL (
				SELECT d.id, d.next_attempt_at
				FROM deliveries d
				WHERE d.endpoint_id = e.id
				  AND d.status IN ('pending', 'delivering')
				  AND d.next_attempt_at <= now()
				ORDER BY d.next_attempt_at
				LIMIT coalesce(c.capacity, $5)
				FOR UPDATE SKIP LOCKED
			) q
			WHERE e.status = 'active'
			ORDER BY q.next_attempt_at
			LIMIT $1
		), claimed AS (
			UPDATE deliveries d
			SET status = 'delivering',
			    claim_seq = d.claim_seq + 1,
			    next_attempt_at = now() + make_interval(secs => $2)
			FROM due
			WHERE d.id = due.id
			RETURNING d.id, d.claim_seq, d.attempts, d.expires_at, d.event_id, d.endpoint_id
		)
		SELECT c.id, c.claim_seq, c.attempts, c.expires_at <= now(),
		       ev.id, ev.type, ev.payload,
		       e.id, e.url, e.secret_ciphertext, e.rate_per_second
		FROM claimed c
		JOIN events ev ON ev.id = c.event_id
		JOIN endpoints e ON e.id = c.endpoint_id`,
		r.Limit, r.Lease.Seconds(), endpoints, capacities, r.PerEndpoint)

	claims, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Claim, error) {
		var c domain.Claim
		var sealed []byte
		if err := row.Scan(&c.DeliveryID, &c.Seq, &c.Attempts, &c.Expired,
			&c.EventID, &c.EventType, &c.Payload,
			&c.EndpointID, &c.URL, &sealed, &c.RatePerSecond); err != nil {
			return c, err
		}
		// A secret that cannot be decrypted stays zero and fails only its own
		// delivery. Returning the error would block the whole queue.
		c.Secret, _ = s.openSecret(c.EndpointID, sealed)
		return c, nil
	})
	return claims, wrap("claim deliveries", err)
}

// Complete records an attempt and moves the delivery on, in one statement.
func (s *Store) Complete(ctx context.Context, c domain.Claim, o domain.Outcome, next domain.Transition) error {
	tag, err := s.pool.Exec(ctx, `
		WITH updated AS (
			UPDATE deliveries
			SET status = $3,
			    attempts = attempts + 1,
			    next_attempt_at = now() + make_interval(secs => $4),
			    last_status_code = $5,
			    last_error = $6,
			    completed_at = CASE WHEN $3 = 'pending' THEN NULL ELSE now() END
			WHERE id = $1 AND claim_seq = $2 AND status = 'delivering'
			RETURNING id, attempts
		)
		INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, response_snippet, duration_ms)
		SELECT id, attempts, $5, $6, $7, $8 FROM updated`,
		c.DeliveryID, c.Seq, string(next.Status), next.Delay.Seconds(),
		o.StatusCode, o.Error, o.ResponseSnippet, o.Duration.Milliseconds())
	return leaseResult("complete delivery", tag, err)
}

// Defer returns a delivery to the queue without counting an attempt.
func (s *Store) Defer(ctx context.Context, c domain.Claim, wait time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'pending', next_attempt_at = now() + make_interval(secs => $3)
		WHERE id = $1 AND claim_seq = $2 AND status = 'delivering'`,
		c.DeliveryID, c.Seq, wait.Seconds())
	return leaseResult("defer delivery", tag, err)
}

// Expire marks a delivery dead without an attempt.
func (s *Store) Expire(ctx context.Context, c domain.Claim) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'dead', completed_at = now(),
		    last_error = 'expired after ' || attempts || ' attempts; last error: ' || last_error
		WHERE id = $1 AND claim_seq = $2 AND status = 'delivering'`,
		c.DeliveryID, c.Seq)
	return leaseResult("expire delivery", tag, err)
}

// leaseResult reports ErrLeaseLost when a statement guarded by the fencing
// token matched no row.
func leaseResult(action string, tag pgconn.CommandTag, err error) error {
	if err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

// QueueStats describes the backlog.
type QueueStats struct {
	Pending    int64
	Delivering int64
	OldestDue  time.Duration // how long the oldest due delivery has waited
}

// Stats reads the backlog from the index of unfinished deliveries.
func (s *Store) Stats(ctx context.Context) (QueueStats, error) {
	var stats QueueStats
	var oldest float64
	err := s.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status = 'pending'),
		       count(*) FILTER (WHERE status = 'delivering'),
		       coalesce(extract(epoch FROM now() - min(next_attempt_at)), 0)::float8
		FROM deliveries
		WHERE status IN ('pending', 'delivering')`,
	).Scan(&stats.Pending, &stats.Delivering, &oldest)
	stats.OldestDue = time.Duration(max(oldest, 0) * float64(time.Second))
	return stats, wrap("queue stats", err)
}
