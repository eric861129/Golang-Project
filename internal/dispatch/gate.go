package dispatch

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/time/rate"

	"github.com/eric861129/Golang-Project/internal/breaker"
	"github.com/eric861129/Golang-Project/internal/domain"
)

// Reasons for putting a claimed delivery back without attempting it.
const (
	reasonBusy     = "endpoint_busy"
	reasonThrottle = "rate_limited"
	reasonBreaker  = "circuit_open"
	reasonShutdown = "shutdown"
)

// busyWait is how long a delivery steps aside when its endpoint already uses
// its full share of the workers.
const busyWait = 200 * time.Millisecond

// gate decides whether an endpoint may receive a request right now. It keeps
// one bad endpoint from using up the workers that all endpoints share.
//
// The state is local to the process. With several instances each one enforces
// the limits on its own; docs/adr/0004 explains why that is acceptable.
type gate struct {
	breaker     *breaker.Breaker[uuid.UUID]
	maxInFlight int

	mu       sync.Mutex
	inFlight map[uuid.UUID]int
	limiters map[uuid.UUID]*rate.Limiter
}

func newGate(maxInFlight, breakerThreshold int, breakerCooldown time.Duration) *gate {
	return &gate{
		breaker:     breaker.New[uuid.UUID](breakerThreshold, breakerCooldown),
		maxInFlight: maxInFlight,
		inFlight:    make(map[uuid.UUID]int),
		limiters:    make(map[uuid.UUID]*rate.Limiter),
	}
}

// refusal says why and for how long a delivery has to wait.
type refusal struct {
	reason string
	wait   time.Duration
}

// enter admits a request, in which case leave must be called when it ends, or
// refuses it. The breaker is asked last because asking it can use up a probe.
func (g *gate) enter(c domain.Claim) (leave func(), refused *refusal) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.inFlight[c.EndpointID] >= g.maxInFlight {
		return nil, &refusal{reasonBusy, busyWait}
	}
	if wait := g.reserveRate(c); wait > 0 {
		return nil, &refusal{reasonThrottle, wait}
	}
	if wait, ok := g.breaker.Allow(c.EndpointID); !ok {
		return nil, &refusal{reasonBreaker, wait}
	}

	g.inFlight[c.EndpointID]++
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.inFlight[c.EndpointID]--; g.inFlight[c.EndpointID] == 0 {
			delete(g.inFlight, c.EndpointID)
		}
	}, nil
}

// reserveRate takes a token and returns 0, or returns how long to wait.
func (g *gate) reserveRate(c domain.Claim) time.Duration {
	limit := rate.Limit(c.RatePerSecond)
	limiter, ok := g.limiters[c.EndpointID]
	if !ok {
		limiter = rate.NewLimiter(limit, c.RatePerSecond)
		g.limiters[c.EndpointID] = limiter
	} else if limiter.Limit() != limit {
		limiter.SetLimit(limit)
		limiter.SetBurst(c.RatePerSecond)
	}
	now := time.Now()
	reservation := limiter.ReserveN(now, 1)
	wait := reservation.DelayFrom(now)
	if wait > 0 {
		reservation.CancelAt(now)
	}
	return wait
}

// report feeds the result of a request back to the breaker.
func (g *gate) report(endpoint uuid.UUID, outcome domain.Outcome) {
	switch outcome.Kind {
	case domain.OutcomeSuccess:
		g.breaker.Success(endpoint)
	case domain.OutcomeRetryable:
		g.breaker.Failure(endpoint)
	case domain.OutcomeThrottled, domain.OutcomePermanent:
		// The endpoint answered, or no request was made. Neither says that
		// the endpoint is down.
	}
}
