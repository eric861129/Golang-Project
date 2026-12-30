package dispatch_test

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/dispatch"
	"github.com/eric861129/Golang-Project/internal/domain"
)

// These tests run inside synctest bubbles: time is simulated and only moves
// when every goroutine is blocked. Hours of retries take milliseconds, and
// the results do not depend on how fast the machine is.

var (
	testConfig = dispatch.Config{
		Concurrency: 4, EndpointConcurrency: 2,
		PollInterval: 100 * time.Millisecond, SendTimeout: 15 * time.Second,
		Lease: time.Minute, DrainTimeout: 20 * time.Second,
		BreakerThreshold: 1000, BreakerCooldown: time.Minute,
	}
	testRetry = domain.RetryPolicy{MaxAttempts: 5, BaseDelay: time.Second, MaxDelay: time.Minute}
)

// memoryStore is a queue with the same lease and fencing rules as PostgreSQL.
type memoryStore struct {
	mu       sync.Mutex
	items    []*item
	deferred int
}

type item struct {
	claim       domain.Claim
	status      domain.DeliveryStatus
	due         time.Time
	completedAt time.Time
}

func (s *memoryStore) add(endpoint uuid.UUID, n int) []*item {
	s.mu.Lock()
	defer s.mu.Unlock()
	var added []*item
	for range n {
		added = append(added, &item{
			claim:  domain.Claim{DeliveryID: uuid.New(), EndpointID: endpoint, RatePerSecond: 1000},
			status: domain.StatusPending, due: time.Now(),
		})
	}
	s.items = append(s.items, added...)
	return added
}

func (s *memoryStore) Claim(_ context.Context, r domain.ClaimRequest) ([]domain.Claim, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	slices.SortStableFunc(s.items, func(a, b *item) int { return cmp.Compare(a.due.UnixNano(), b.due.UnixNano()) })
	var claims []domain.Claim
	taken := map[uuid.UUID]int{}
	for _, it := range s.items {
		room, limited := r.Capacity[it.claim.EndpointID]
		if !limited {
			room = r.PerEndpoint
		}
		unfinished := it.status == domain.StatusPending || it.status == domain.StatusDelivering
		if len(claims) == r.Limit || taken[it.claim.EndpointID] >= room || !unfinished || it.due.After(time.Now()) {
			continue
		}
		it.status, it.due = domain.StatusDelivering, time.Now().Add(r.Lease)
		it.claim.Seq++
		taken[it.claim.EndpointID]++
		claims = append(claims, it.claim)
	}
	return claims, nil
}

func (s *memoryStore) update(c domain.Claim, change func(*item)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, it := range s.items {
		if it.claim.DeliveryID == c.DeliveryID && it.claim.Seq == c.Seq && it.status == domain.StatusDelivering {
			change(it)
			return nil
		}
	}
	return domain.ErrLeaseLost
}

func (s *memoryStore) Complete(ctx context.Context, c domain.Claim, _ domain.Outcome, next domain.Transition) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.update(c, func(it *item) {
		it.claim.Attempts++
		it.status, it.due, it.completedAt = next.Status, time.Now().Add(next.Delay), time.Now()
	})
}

func (s *memoryStore) Defer(ctx context.Context, c domain.Claim, wait time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.update(c, func(it *item) {
		it.status, it.due = domain.StatusPending, time.Now().Add(wait)
		s.deferred++
	})
}

func (s *memoryStore) Expire(_ context.Context, c domain.Claim) error {
	return s.update(c, func(it *item) { it.status = domain.StatusDead })
}

type senderFunc func(ctx context.Context, c domain.Claim) domain.Outcome

func (f senderFunc) Send(ctx context.Context, c domain.Claim) domain.Outcome { return f(ctx, c) }

type noObserver struct{}

func (noObserver) AttemptFinished(domain.OutcomeKind, time.Duration) {}
func (noObserver) DeliveryDeferred(string)                           {}
func (noObserver) DeliveryDied()                                     {}

// start runs a dispatcher and returns a function that shuts it down and
// reports how long the shutdown took.
func start(t *testing.T, cfg dispatch.Config, store *memoryStore, sender senderFunc) (stop func() time.Duration) {
	t.Helper()
	d, err := dispatch.New(cfg, testRetry, store, sender, noObserver{}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan error, 1)
	go func() { finished <- d.Run(ctx) }()
	return func() time.Duration {
		began := time.Now()
		cancel()
		if err := <-finished; err != nil {
			t.Errorf("Run = %v", err)
		}
		return time.Since(began)
	}
}

var (
	success = domain.Outcome{Kind: domain.OutcomeSuccess, StatusCode: 200}
	failure = domain.Outcome{Kind: domain.OutcomeRetryable, StatusCode: 500}
)

func TestRetriesWithBackoffUntilSuccess(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		began := time.Now()
		calls := 0
		stop := start(t, testConfig, store, func(context.Context, domain.Claim) domain.Outcome {
			if calls++; calls < 4 {
				return failure
			}
			return success
		})
		time.Sleep(time.Hour)
		stop()

		if it.status != domain.StatusSucceeded || it.claim.Attempts != 4 {
			t.Fatalf("status %s after %d attempts, want succeeded after 4", it.status, it.claim.Attempts)
		}
		// Backoff windows of 1s, 2s and 4s with jitter in the upper half.
		if took := it.completedAt.Sub(began); took < 3500*time.Millisecond || took > 8*time.Second {
			t.Errorf("succeeded after %v, want between 3.5s and 8s", took)
		}
	})
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		stop := start(t, testConfig, store, func(context.Context, domain.Claim) domain.Outcome { return failure })
		time.Sleep(time.Hour)
		stop()
		if it.status != domain.StatusDead || it.claim.Attempts != testRetry.MaxAttempts {
			t.Errorf("status %s after %d attempts", it.status, it.claim.Attempts)
		}
	})
}

func TestExpiredDeliveryIsNotSent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		it.claim.Expired = true
		stop := start(t, testConfig, store, func(context.Context, domain.Claim) domain.Outcome {
			t.Error("sent an expired delivery")
			return success
		})
		time.Sleep(time.Second)
		stop()
		if it.status != domain.StatusDead {
			t.Errorf("status = %s, want dead", it.status)
		}
	})
}

func TestSlowEndpointDoesNotBlockOthers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		slow, healthy := uuid.New(), uuid.New()
		store.add(slow, 50)
		last := store.add(healthy, 1)[0] // behind everything else in the queue
		began := time.Now()

		var mu sync.Mutex
		running, peak := 0, 0
		stop := start(t, testConfig, store, func(_ context.Context, c domain.Claim) domain.Outcome {
			if c.EndpointID == healthy {
				return success
			}
			mu.Lock()
			running++
			peak = max(peak, running)
			mu.Unlock()
			time.Sleep(10 * time.Second)
			mu.Lock()
			running--
			mu.Unlock()
			return success
		})
		time.Sleep(5 * time.Second)
		synctest.Wait()

		if last.status != domain.StatusSucceeded {
			t.Errorf("the healthy endpoint is still waiting after 5s, status %s", last.status)
		} else if took := last.completedAt.Sub(began); took > time.Second {
			t.Errorf("the healthy endpoint waited %v", took)
		}
		if peak != testConfig.EndpointConcurrency {
			t.Errorf("%d requests ran at once against one endpoint, want %d", peak, testConfig.EndpointConcurrency)
		}
		stop()
	})
}

// A backlog must flow at full speed without being claimed and put back over
// and over, because each round trip costs two writes.
func TestBacklogOfOneEndpointFlowsWithoutChurn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		items := store.add(uuid.New(), 100)
		stop := start(t, testConfig, store, func(context.Context, domain.Claim) domain.Outcome {
			time.Sleep(10 * time.Millisecond)
			return success
		})
		time.Sleep(550 * time.Millisecond) // 100 requests of 10ms, 2 at a time, take 500ms
		stop()
		for _, it := range items {
			if it.status != domain.StatusSucceeded {
				t.Fatalf("a delivery is still %s, the endpoint was not kept busy", it.status)
			}
		}
		if store.deferred != 0 {
			t.Errorf("%d claims were put back without an attempt", store.deferred)
		}
	})
}

func TestOpenCircuitSavesAttempts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig
		cfg.BreakerThreshold, cfg.BreakerCooldown = 3, 10*time.Minute
		store := &memoryStore{}
		items := store.add(uuid.New(), 20)
		calls := 0
		var mu sync.Mutex
		stop := start(t, cfg, store, func(context.Context, domain.Claim) domain.Outcome {
			mu.Lock()
			defer mu.Unlock()
			calls++
			return failure
		})
		time.Sleep(9 * time.Minute)
		stop()

		// Requests already admitted when the circuit opens may still finish.
		if limit := cfg.BreakerThreshold + cfg.EndpointConcurrency; calls > limit {
			t.Errorf("%d requests reached a failing endpoint, want at most %d", calls, limit)
		}
		for _, it := range items {
			if it.status != domain.StatusPending {
				t.Fatalf("a delivery became %s while the circuit was open", it.status)
			}
		}
	})
}

func TestShutdownWaitsForRunningRequests(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		stop := start(t, testConfig, store, func(ctx context.Context, _ domain.Claim) domain.Outcome {
			select {
			case <-time.After(5 * time.Second):
				return success
			case <-ctx.Done():
				return failure
			}
		})
		time.Sleep(time.Second)
		if took := stop(); took != 4*time.Second {
			t.Errorf("shutdown took %v, want the 4s the request still needed", took)
		}
		if it.status != domain.StatusSucceeded {
			t.Errorf("status = %s, want succeeded", it.status)
		}
	})
}

func TestShutdownReturnsUnfinishedWorkToTheQueue(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig
		cfg.DrainTimeout = 2 * time.Second
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		stop := start(t, cfg, store, func(ctx context.Context, _ domain.Claim) domain.Outcome {
			<-ctx.Done()
			return failure
		})
		time.Sleep(time.Second)
		if took := stop(); took != cfg.DrainTimeout {
			t.Errorf("shutdown took %v, want %v", took, cfg.DrainTimeout)
		}
		if it.status != domain.StatusPending || it.claim.Attempts != 0 || it.due.After(time.Now()) {
			t.Errorf("status %s, %d attempts, due in %v; want pending, 0 attempts, due now",
				it.status, it.claim.Attempts, time.Until(it.due))
		}
	})
}

func TestPanicIsContainedAndRetriedAfterTheLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		store := &memoryStore{}
		it := store.add(uuid.New(), 1)[0]
		calls := 0
		stop := start(t, testConfig, store, func(context.Context, domain.Claim) domain.Outcome {
			if calls++; calls == 1 {
				panic("boom")
			}
			return success
		})
		time.Sleep(testConfig.Lease + time.Second)
		stop()
		if it.status != domain.StatusSucceeded || calls != 2 {
			t.Errorf("status %s after %d calls", it.status, calls)
		}
	})
}

func TestWakeSkipsThePollInterval(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := testConfig
		cfg.PollInterval = time.Hour
		store := &memoryStore{}
		sender := senderFunc(func(context.Context, domain.Claim) domain.Outcome { return success })
		d, err := dispatch.New(cfg, testRetry, store, sender, noObserver{}, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		finished := make(chan error, 1)
		go func() { finished <- d.Run(ctx) }()
		synctest.Wait() // the dispatcher now sleeps for an hour

		it := store.add(uuid.New(), 1)[0]
		d.Wake()
		synctest.Wait()
		if it.status != domain.StatusSucceeded {
			t.Errorf("status = %s right after Wake", it.status)
		}
		cancel()
		if err := <-finished; err != nil {
			t.Errorf("Run = %v", err)
		}
	})
}
