package domain

import "time"

// OutcomeKind classifies the result of an attempt.
type OutcomeKind string

// Outcome kinds.
const (
	OutcomeSuccess   OutcomeKind = "success"
	OutcomeRetryable OutcomeKind = "retryable"
	// OutcomeThrottled is a retryable result from a receiver that is healthy
	// but asks for a slower pace, so it must not trip the circuit breaker.
	OutcomeThrottled OutcomeKind = "throttled"
	// OutcomePermanent can never succeed, so retrying is pointless.
	OutcomePermanent OutcomeKind = "permanent"
)

// Outcome is what happened when a request was sent.
type Outcome struct {
	Kind            OutcomeKind
	StatusCode      int // 0 when no response arrived
	Error           string
	ResponseSnippet string
	RetryAfter      time.Duration // requested by the receiver, 0 when absent
	Duration        time.Duration
}

// Transition is the next state of a delivery.
type Transition struct {
	Status DeliveryStatus
	Delay  time.Duration // time until the next attempt when Status is pending
}

// RetryPolicy decides what follows an attempt.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// Next returns the state that follows attempt number attempt (from 1).
// jitter must be in [0, 1); passing it in keeps the function pure.
func (p RetryPolicy) Next(attempt int, outcome Outcome, jitter float64) Transition {
	switch {
	case outcome.Kind == OutcomeSuccess:
		return Transition{Status: StatusSucceeded}
	case outcome.Kind == OutcomePermanent, attempt >= p.MaxAttempts:
		return Transition{Status: StatusDead}
	}
	// A receiver may slow us down, but not beyond MaxDelay: otherwise one
	// absurd Retry-After header could park a delivery until it expires.
	delay := max(p.backoff(attempt, jitter), min(outcome.RetryAfter, p.MaxDelay))
	return Transition{Status: StatusPending, Delay: delay}
}

// backoff doubles the delay each attempt up to MaxDelay and picks a point in
// the upper half of that window, so that deliveries which failed together do
// not all come back together.
func (p RetryPolicy) backoff(attempt int, jitter float64) time.Duration {
	window := p.BaseDelay
	for i := 1; i < attempt && window < p.MaxDelay; i++ {
		window *= 2
	}
	window = min(window, p.MaxDelay)
	half := window / 2
	return half + time.Duration(float64(window-half)*jitter)
}
