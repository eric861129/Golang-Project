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
	onLeave     func() // called whenever a request has ended

	mu       sync.Mutex
	inFlight map[uuid.UUID]int
	limiters map[uuid.UUID]*rate.Limiter
}

func newGate(maxInFlight, breakerThreshold int, breakerCooldown time.Duration, onLeave func()) *gate {
	return &gate{
		breaker:     breaker.New[uuid.UUID](breakerThreshold, breakerCooldown),
		maxInFlight: maxInFlight,
		onLeave:     onLeave,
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
	return func() { g.leave(c.EndpointID) }, nil
}

func (g *gate) leave(endpoint uuid.UUID) {
	g.mu.Lock()
	if g.inFlight[endpoint]--; g.inFlight[endpoint] == 0 {
		delete(g.inFlight, endpoint)
	}
	g.mu.Unlock()
	// Not only when the endpoint was full: the dispatcher may be claiming at
	// this moment with a capacity that it read before this request ended.
	g.onLeave()
}

// capacity returns how many requests the endpoints can take right now.
// Endpoints without an entry can take maxInFlight.
func (g *gate) capacity() map[uuid.UUID]int {
	g.mu.Lock()
	defer g.mu.Unlock()
	room := make(map[uuid.UUID]int)
	limit := func(endpoint uuid.UUID, n int) {
		if current, ok := room[endpoint]; !ok || n < current {
			room[endpoint] = max(n, 0)
		}
	}
	for endpoint, n := range g.inFlight {
		limit(endpoint, g.maxInFlight-n)
	}
	for endpoint, limiter := range g.limiters {
		if tokens := int(limiter.Tokens()); tokens < g.maxInFlight {
			limit(endpoint, tokens)
		}
	}
	for endpoint, probeDue := range g.breaker.Open() {
		if probeDue {
			limit(endpoint, 1)
		} else {
			limit(endpoint, 0)
		}
	}
	return room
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
