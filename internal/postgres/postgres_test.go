package postgres_test

import (
	"bytes"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/postgres"
	"github.com/eric861129/Golang-Project/internal/postgres/pgtest"
	"github.com/eric861129/Golang-Project/internal/relay"
	"github.com/eric861129/Golang-Project/internal/secretbox"
	"github.com/eric861129/Golang-Project/webhook"
)

const ttl = time.Hour

func newStore(t *testing.T) (*postgres.Store, *pgxpool.Pool) {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), pgtest.NewURL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := postgres.Migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	return postgres.NewStore(pool, newBox(t, 1)), pool
}

func newBox(t *testing.T, fill byte) *secretbox.Box {
	t.Helper()
	box, err := secretbox.New(bytes.Repeat([]byte{fill}, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	return box
}

func addEndpoint(t *testing.T, s *postgres.Store, eventTypes ...string) domain.Endpoint {
	t.Helper()
	e, err := s.InsertEndpoint(t.Context(), domain.Endpoint{
		ID: uuid.New(), URL: "https://example.com", EventTypes: append([]string{}, eventTypes...),
		Secret: webhook.NewSecret(), RatePerSecond: 10, Status: domain.EndpointActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func publish(t *testing.T, s *postgres.Store, eventType, key, payload string) (domain.PublishResult, error) {
	t.Helper()
	return s.PublishEvent(t.Context(), domain.Event{
		ID: uuid.New(), Type: eventType, Payload: []byte(payload), IdempotencyKey: key,
	}, ttl)
}

func mustPublish(t *testing.T, s *postgres.Store, eventType string) domain.PublishResult {
	t.Helper()
	result, err := publish(t, s, eventType, "", `{}`)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func claim(t *testing.T, s *postgres.Store, limit int, lease time.Duration) []domain.Claim {
	t.Helper()
	claims, err := s.Claim(t.Context(), domain.ClaimRequest{Limit: limit, PerEndpoint: limit, Lease: lease})
	if err != nil {
		t.Fatal(err)
	}
	return claims
}

func TestMigrateIsSafeToRunConcurrentlyAndRepeatedly(t *testing.T) {
	t.Parallel()
	pool, err := pgxpool.New(t.Context(), pgtest.NewURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := postgres.Migrate(t.Context(), pool); err != nil {
				t.Errorf("Migrate: %v", err)
			}
		})
	}
	wg.Wait()
}

func TestPublishQueuesOneDeliveryPerSubscriber(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	everything := addEndpoint(t, s)
	invoices := addEndpoint(t, s, "invoice.paid", "invoice.void")
	addEndpoint(t, s, "user.created")
	disabled := addEndpoint(t, s)
	if _, err := s.SetEndpointStatus(t.Context(), disabled.ID, domain.EndpointDisabled); err != nil {
		t.Fatal(err)
	}

	if got := mustPublish(t, s, "invoice.paid").Deliveries; got != 2 {
		t.Errorf("queued %d deliveries, want 2", got)
	}
	var targets []uuid.UUID
	for _, c := range claim(t, s, 10, time.Minute) {
		targets = append(targets, c.EndpointID)
	}
	if len(targets) != 2 || !slices.Contains(targets, everything.ID) || !slices.Contains(targets, invoices.ID) {
		t.Errorf("claimed deliveries for %v", targets)
	}
}

func TestIdempotencyKeyUnderConcurrency(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)

	var mu sync.Mutex
	ids, originals := map[uuid.UUID]bool{}, 0
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			result, err := publish(t, s, "a.b", "order-1", `{"n":1}`)
			if err != nil {
				t.Errorf("publish: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[result.EventID] = true
			if !result.Duplicate {
				originals++
			}
			if result.Deliveries != 1 {
				t.Errorf("reported %d deliveries, want 1", result.Deliveries)
			}
		})
	}
	wg.Wait()
	if len(ids) != 1 || originals != 1 {
		t.Errorf("20 identical requests made %d events, %d of them reported as new", len(ids), originals)
	}
	if got := len(claim(t, s, 100, time.Minute)); got != 1 {
		t.Errorf("queued %d deliveries, want 1", got)
	}

	for name, err := range map[string]error{
		"other payload": second(publish(t, s, "a.b", "order-1", `{"n":2}`)),
		"other type":    second(publish(t, s, "a.c", "order-1", `{"n":1}`)),
	} {
		if !errors.Is(err, domain.ErrIdempotencyConflict) {
			t.Errorf("%s: err = %v, want ErrIdempotencyConflict", name, err)
		}
	}
}

func second[T any](_ T, err error) error { return err }

func TestConcurrentClaimsNeverOverlap(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)
	const total = 200
	for range total {
		mustPublish(t, s, "a.b")
	}

	var mu sync.Mutex
	seen := map[uuid.UUID]int{}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for {
				claims, err := s.Claim(t.Context(), domain.ClaimRequest{Limit: 7, PerEndpoint: 7, Lease: time.Minute})
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				if len(claims) == 0 {
					return
				}
				mu.Lock()
				for _, c := range claims {
					seen[c.DeliveryID]++
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()

	if len(seen) != total {
		t.Errorf("claimed %d different deliveries, want %d", len(seen), total)
	}
	for id, times := range seen {
		if times != 1 {
			t.Errorf("delivery %s was claimed %d times", id, times)
		}
	}
}

func TestBacklogOfOneEndpointDoesNotHideOthers(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	busy, full, idle := addEndpoint(t, s, "busy"), addEndpoint(t, s, "full"), addEndpoint(t, s, "idle")
	for range 20 {
		mustPublish(t, s, "busy")
		mustPublish(t, s, "full")
	}
	mustPublish(t, s, "idle") // the newest, behind both backlogs

	claims, err := s.Claim(t.Context(), domain.ClaimRequest{
		Limit: 10, PerEndpoint: 5, Lease: time.Minute,
		Capacity: map[uuid.UUID]int{busy.ID: 2, full.ID: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := map[uuid.UUID]int{}
	for _, c := range claims {
		got[c.EndpointID]++
	}
	if got[busy.ID] != 2 || got[full.ID] != 0 || got[idle.ID] != 1 {
		t.Errorf("claimed %d busy, %d full, %d idle; want 2, 0, 1", got[busy.ID], got[full.ID], got[idle.ID])
	}
}

func TestExpiredLeaseReturnsWorkAndFencesOffTheOldOwner(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)
	mustPublish(t, s, "a.b")

	stale := claim(t, s, 1, 100*time.Millisecond)[0]
	if got := claim(t, s, 1, time.Minute); len(got) != 0 {
		t.Fatal("a leased delivery was claimed again")
	}
	time.Sleep(150 * time.Millisecond)
	current := claim(t, s, 1, time.Minute)
	if len(current) != 1 {
		t.Fatal("the delivery did not come back after its lease")
	}

	ok := domain.Outcome{Kind: domain.OutcomeSuccess, StatusCode: 200}
	dead := domain.Transition{Status: domain.StatusDead}
	succeeded := domain.Transition{Status: domain.StatusSucceeded}
	for name, err := range map[string]error{
		"complete": s.Complete(t.Context(), stale, ok, dead),
		"defer":    s.Defer(t.Context(), stale, 0),
		"expire":   s.Expire(t.Context(), stale),
	} {
		if !errors.Is(err, domain.ErrLeaseLost) {
			t.Errorf("%s by the old owner: err = %v, want ErrLeaseLost", name, err)
		}
	}
	if err := s.Complete(t.Context(), current[0], ok, succeeded); err != nil {
		t.Fatalf("complete by the new owner: %v", err)
	}
	delivery, attempts, err := s.GetDelivery(t.Context(), stale.DeliveryID)
	if err != nil || delivery.Status != domain.StatusSucceeded || len(attempts) != 1 {
		t.Errorf("delivery %+v with %d attempts, err %v", delivery, len(attempts), err)
	}
}

func TestRetryReplayAndHistory(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)
	mustPublish(t, s, "a.b")
	id := claim(t, s, 1, time.Minute)[0]

	if err := s.ReplayDelivery(t.Context(), id.DeliveryID, ttl); !errors.Is(err, domain.ErrNotReplayable) {
		t.Errorf("replay while delivering: err = %v, want ErrNotReplayable", err)
	}
	failed := domain.Outcome{StatusCode: 500, Error: "endpoint returned 500", ResponseSnippet: "oops", Duration: 12 * time.Millisecond}
	if err := s.Complete(t.Context(), id, failed, domain.Transition{Status: domain.StatusPending, Delay: time.Hour}); err != nil {
		t.Fatal(err)
	}
	if got := claim(t, s, 1, time.Minute); len(got) != 0 {
		t.Fatal("a delivery was claimed before its retry was due")
	}
	if err := s.ReplayDelivery(t.Context(), uuid.New(), ttl); !errors.Is(err, domain.ErrNotFound) {
		t.Errorf("replay of an unknown delivery: err = %v, want ErrNotFound", err)
	}

	mustPublish(t, s, "a.b")
	c := claim(t, s, 1, time.Minute)[0]
	if err := s.Complete(t.Context(), c, failed, domain.Transition{Status: domain.StatusDead}); err != nil {
		t.Fatal(err)
	}
	if err := s.ReplayDelivery(t.Context(), c.DeliveryID, ttl); err != nil {
		t.Fatal(err)
	}
	again := claim(t, s, 1, time.Minute)
	if len(again) != 1 || again[0].DeliveryID != c.DeliveryID || again[0].Attempts != 0 {
		t.Fatalf("claims after replay = %+v", again)
	}
	delivery, attempts, err := s.GetDelivery(t.Context(), c.DeliveryID)
	if err != nil {
		t.Fatal(err)
	}
	if delivery.CompletedAt != nil {
		t.Error("a replayed delivery still has a completion time")
	}
	if len(attempts) != 1 || attempts[0].ResponseSnippet != "oops" || attempts[0].Duration != 12*time.Millisecond {
		t.Errorf("history was not kept: %+v", attempts)
	}
}

func TestDisabledEndpointPausesItsQueue(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	e := addEndpoint(t, s)
	mustPublish(t, s, "a.b")
	for _, step := range []struct {
		status domain.EndpointStatus
		want   int
	}{{domain.EndpointDisabled, 0}, {domain.EndpointActive, 1}} {
		if _, err := s.SetEndpointStatus(t.Context(), e.ID, step.status); err != nil {
			t.Fatal(err)
		}
		if got := len(claim(t, s, 10, time.Minute)); got != step.want {
			t.Errorf("%s: claimed %d deliveries, want %d", step.status, got, step.want)
		}
	}
}

func TestClaimCarriesExactPayloadAndSecret(t *testing.T) {
	t.Parallel()
	s, pool := newStore(t)
	e := addEndpoint(t, s)
	const payload = `{"b": 1.0,  "a":"\u00e9", "b":2}` // jsonb would change every part of this
	if _, err := publish(t, s, "a.b", "", payload); err != nil {
		t.Fatal(err)
	}

	var stored []byte
	if err := pool.QueryRow(t.Context(), `SELECT secret_ciphertext FROM endpoints`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stored, []byte("whsec_")) {
		t.Error("the secret is stored in plain text")
	}

	withWrongKey := postgres.NewStore(pool, newBox(t, 2))
	if got := claim(t, withWrongKey, 1, time.Millisecond); len(got) != 1 || !got[0].Secret.IsZero() {
		t.Errorf("with a wrong key: %+v, want one claim without a secret", got)
	}
	time.Sleep(20 * time.Millisecond)
	got := claim(t, s, 1, time.Minute)[0]
	if string(got.Payload) != payload {
		t.Errorf("payload = %s, want %s", got.Payload, payload)
	}
	if got.Secret.Reveal() != e.Secret.Reveal() {
		t.Error("the secret changed on its way through the database")
	}
}

func TestExpiredDeliveryIsFlagged(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)
	if _, err := s.PublishEvent(t.Context(), domain.Event{ID: uuid.New(), Type: "a", Payload: []byte(`1`)}, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	c := claim(t, s, 1, time.Minute)[0]
	if !c.Expired {
		t.Fatal("the claim is not marked as expired")
	}
	if err := s.Expire(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	if d, _, err := s.GetDelivery(t.Context(), c.DeliveryID); err != nil || d.Status != domain.StatusDead || d.LastError == "" {
		t.Errorf("delivery = %+v, err %v", d, err)
	}
}

func TestListDeliveriesFiltersAndPages(t *testing.T) {
	t.Parallel()
	s, _ := newStore(t)
	addEndpoint(t, s)
	addEndpoint(t, s)
	var last domain.PublishResult
	for range 5 {
		last = mustPublish(t, s, "a.b") // two deliveries share each created_at
	}

	seen := map[uuid.UUID]bool{}
	filter := relay.DeliveryFilter{Limit: 3}
	for page := 0; ; page++ {
		list, err := s.ListDeliveries(t.Context(), filter)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) == 0 {
			break
		}
		if page > 10 {
			t.Fatal("paging does not end")
		}
		for _, d := range list {
			if seen[d.ID] {
				t.Errorf("delivery %s appears on two pages", d.ID)
			}
			seen[d.ID] = true
		}
		tail := list[len(list)-1]
		filter.Before = &relay.Cursor{CreatedAt: tail.CreatedAt, ID: tail.ID}
	}
	if len(seen) != 10 {
		t.Errorf("paging returned %d deliveries, want 10", len(seen))
	}

	for _, tt := range []struct {
		filter relay.DeliveryFilter
		want   int
	}{
		{relay.DeliveryFilter{Limit: 100, EventID: last.EventID}, 2},
		{relay.DeliveryFilter{Limit: 100, Status: domain.StatusPending}, 10},
		{relay.DeliveryFilter{Limit: 100, Status: domain.StatusDead}, 0},
	} {
		if list, err := s.ListDeliveries(t.Context(), tt.filter); err != nil || len(list) != tt.want {
			t.Errorf("%+v: %d deliveries, err %v; want %d", tt.filter, len(list), err, tt.want)
		}
	}
}
