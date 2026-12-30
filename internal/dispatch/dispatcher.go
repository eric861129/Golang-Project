// Package dispatch moves queued deliveries to their endpoints. It owns the
// concurrency of the relay: how many requests run, when a request may start,
// and what happens to running requests at shutdown.
package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"github.com/eric861129/Golang-Project/internal/domain"
)

// Store is the queue as the dispatcher needs it.
type Store interface {
	// Claim leases due deliveries. A delivery whose lease runs out becomes due
	// again, which is how work of a crashed process returns.
	Claim(ctx context.Context, r domain.ClaimRequest) ([]domain.Claim, error)
	// Complete records an attempt and the state that follows from it.
	Complete(ctx context.Context, c domain.Claim, o domain.Outcome, next domain.Transition) error
	// Defer returns a delivery to the queue without counting an attempt.
	Defer(ctx context.Context, c domain.Claim, wait time.Duration) error
	// Expire marks a delivery dead because its time to live ran out.
	Expire(ctx context.Context, c domain.Claim) error
}

// Sender performs one delivery request.
type Sender interface {
	Send(ctx context.Context, c domain.Claim) domain.Outcome
}

// Observer receives measurements.
type Observer interface {
	AttemptFinished(kind domain.OutcomeKind, duration time.Duration)
	DeliveryDeferred(reason string)
	DeliveryDied()
}

// Config tunes a Dispatcher.
type Config struct {
	Concurrency         int           // requests in flight in total
	EndpointConcurrency int           // requests in flight per endpoint
	PollInterval        time.Duration // pause between looks at an empty queue
	SendTimeout         time.Duration // limit for one request
	Lease               time.Duration // how long a claim stays exclusive
	DrainTimeout        time.Duration // time for running requests at shutdown
	BreakerThreshold    int
	BreakerCooldown     time.Duration
}

// storeTimeout limits each call to the store.
const storeTimeout = 5 * time.Second

// Validate checks the values, including the one relation that correctness
// depends on: a lease must outlive the longest possible attempt. If it did
// not, every slow request would be sent a second time by another worker.
func (c Config) Validate() error {
	var errs []error
	positive := func(name string, ok bool) {
		if !ok {
			errs = append(errs, fmt.Errorf("%s must be positive", name))
		}
	}
	positive("concurrency", c.Concurrency > 0)
	positive("endpoint concurrency", c.EndpointConcurrency > 0)
	positive("poll interval", c.PollInterval > 0)
	positive("send timeout", c.SendTimeout > 0)
	positive("drain timeout", c.DrainTimeout > 0)
	positive("breaker threshold", c.BreakerThreshold > 0)
	positive("breaker cooldown", c.BreakerCooldown > 0)
	if shortest := c.SendTimeout + storeTimeout; c.Lease <= shortest {
		errs = append(errs, fmt.Errorf("lease (%v) must be longer than the send timeout plus %v for saving the result (%v)",
			c.Lease, storeTimeout, shortest))
	}
	return errors.Join(errs...)
}

// Dispatcher claims due deliveries and sends them.
type Dispatcher struct {
	cfg    Config
	retry  domain.RetryPolicy
	store  Store
	sender Sender
	gate   *gate
	obs    Observer
	log    *slog.Logger
	wake   chan struct{}
}

// New returns a Dispatcher. Call Run to start it.
func New(cfg Config, retry domain.RetryPolicy, store Store, sender Sender, obs Observer, log *slog.Logger) (*Dispatcher, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("dispatch config: %w", err)
	}
	d := &Dispatcher{
		cfg:    cfg,
		retry:  retry,
		store:  store,
		sender: sender,
		obs:    obs,
		log:    log,
		wake:   make(chan struct{}, 1),
	}
	d.gate = newGate(cfg.EndpointConcurrency, cfg.BreakerThreshold, cfg.BreakerCooldown, d.Wake)
	return d, nil
}

// Wake makes the dispatcher look at the queue now instead of at the next
// poll. It never blocks. Losing a signal is harmless: polling is the fallback.
func (d *Dispatcher) Wake() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// OpenCircuits returns how many endpoints are currently cut off.
func (d *Dispatcher) OpenCircuits() int { return len(d.gate.breaker.Open()) }

// errDrainTimeout cancels requests still running when the drain time is up.
var errDrainTimeout = errors.New("shutdown drain timeout")

// Run dispatches until ctx is canceled and then drains: it claims nothing
// new, gives running requests DrainTimeout to finish, and cancels the rest.
// Canceled deliveries go back to the queue without losing an attempt.
func (d *Dispatcher) Run(ctx context.Context) error {
	// Work already started must outlive ctx, or a shutdown signal would cut
	// off every request at once.
	workCtx, abort := context.WithCancelCause(context.WithoutCancel(ctx))
	defer abort(nil)

	var workers sync.WaitGroup
	slots := make(chan struct{}, d.cfg.Concurrency)

	for d.acquire(ctx, slots) {
		// Only claim what can start immediately. A claimed delivery waiting
		// for a free worker would be using up its lease.
		free := 1
		for free < d.cfg.Concurrency && tryAcquire(slots) {
			free++
		}

		claims, err := d.claim(workCtx, free)
		if err != nil {
			d.log.Error("cannot claim deliveries", "error", err)
		}
		for range free - len(claims) {
			<-slots
		}
		for _, c := range claims {
			// Admission happens here and not in the worker, so that the next
			// claim already knows how much room the endpoint has left.
			var pass admission
			if !c.Expired {
				pass.leave, pass.refused = d.gate.enter(c)
			}
			workers.Go(func() {
				defer func() { <-slots }()
				d.process(workCtx, c, pass)
			})
		}
		if len(claims) < free {
			d.idle(ctx) // nothing is due, or no endpoint has room
		}
	}

	return d.drain(&workers, abort)
}

// acquire waits for a free slot. It returns false once ctx is canceled.
func (d *Dispatcher) acquire(ctx context.Context, slots chan<- struct{}) bool {
	if ctx.Err() != nil {
		return false // select picks at random when both cases are ready
	}
	select {
	case slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func tryAcquire(slots chan<- struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (d *Dispatcher) claim(ctx context.Context, limit int) ([]domain.Claim, error) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	return d.store.Claim(ctx, domain.ClaimRequest{
		Limit:       limit,
		PerEndpoint: d.cfg.EndpointConcurrency,
		Capacity:    d.gate.capacity(),
		Lease:       d.cfg.Lease,
	})
}

func (d *Dispatcher) idle(ctx context.Context) {
	timer := time.NewTimer(d.cfg.PollInterval)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-d.wake:
	case <-ctx.Done():
	}
}

func (d *Dispatcher) drain(workers *sync.WaitGroup, abort context.CancelCauseFunc) error {
	done := make(chan struct{})
	go func() {
		workers.Wait()
		close(done)
	}()

	timer := time.NewTimer(d.cfg.DrainTimeout)
	defer timer.Stop()
	select {
	case <-done:
		d.log.Info("dispatcher drained")
	case <-timer.C:
		d.log.Warn("drain timeout reached, returning running deliveries to the queue")
		abort(errDrainTimeout)
		<-done
	}
	return nil
}

// admission is the answer of the gate: either leave or refused is set. For an
// expired delivery the gate is not asked and both are nil.
type admission struct {
	leave   func()
	refused *refusal
}

func (d *Dispatcher) process(ctx context.Context, c domain.Claim, pass admission) {
	log := d.log.With("delivery_id", c.DeliveryID, "event_id", c.EventID, "endpoint_id", c.EndpointID)
	defer func() {
		// One broken delivery must not take the process down. Its lease runs
		// out and it is tried again, until its time to live ends that too.
		if r := recover(); r != nil {
			log.Error("panic while delivering", "panic", r, "stack", string(debug.Stack()))
		}
	}()

	if c.Expired {
		d.obs.DeliveryDied()
		log.Warn("delivery expired")
		d.save(ctx, log, func(ctx context.Context) error { return d.store.Expire(ctx, c) })
		return
	}

	if pass.refused != nil {
		// Spread the returns, or everything refused together comes back together.
		wait := pass.refused.wait + rand.N(busyWait) //nolint:gosec // jitter needs no cryptographic randomness
		d.deferDelivery(ctx, log, c, pass.refused.reason, wait)
		return
	}
	defer pass.leave()

	sendCtx, cancel := context.WithTimeout(ctx, d.cfg.SendTimeout)
	outcome := d.sender.Send(sendCtx, c)
	cancel()

	if outcome.Kind != domain.OutcomeSuccess && errors.Is(context.Cause(ctx), errDrainTimeout) {
		// We canceled the request ourselves, so the endpoint is not to blame.
		d.deferDelivery(ctx, log, c, reasonShutdown, 0)
		return
	}

	d.gate.report(c.EndpointID, outcome)
	d.obs.AttemptFinished(outcome.Kind, outcome.Duration)

	attempt := c.Attempts + 1
	next := d.retry.Next(attempt, outcome, rand.Float64()) //nolint:gosec // jitter, see above
	log = log.With("attempt", attempt, "status_code", outcome.StatusCode, "duration", outcome.Duration)
	switch next.Status {
	case domain.StatusSucceeded:
		log.Debug("delivered")
	case domain.StatusDead:
		d.obs.DeliveryDied()
		log.Warn("delivery is dead", "error", outcome.Error)
	default:
		log.Info("delivery failed, will retry", "error", outcome.Error, "retry_in", next.Delay)
	}
	d.save(ctx, log, func(ctx context.Context) error { return d.store.Complete(ctx, c, outcome, next) })
}

func (d *Dispatcher) deferDelivery(ctx context.Context, log *slog.Logger, c domain.Claim, reason string, wait time.Duration) {
	d.obs.DeliveryDeferred(reason)
	d.save(ctx, log, func(ctx context.Context) error { return d.store.Defer(ctx, c, wait) })
}

// save runs a store call that must also work while the dispatcher is being
// aborted. If it fails, the lease runs out and the delivery is sent again:
// the receiver sees a duplicate, but nothing is lost.
func (d *Dispatcher) save(ctx context.Context, log *slog.Logger, call func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), storeTimeout)
	defer cancel()
	switch err := call(ctx); {
	case errors.Is(err, domain.ErrLeaseLost):
		log.Warn("dropped a late result, another worker owns the delivery")
	case err != nil:
		log.Error("cannot save the delivery, it will be sent again", "error", err)
	}
}
