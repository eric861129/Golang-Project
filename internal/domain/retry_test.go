package domain_test

import (
	"testing"
	"time"

	"github.com/eric861129/Golang-Project/internal/domain"
)

var policy = domain.RetryPolicy{MaxAttempts: 4, BaseDelay: 2 * time.Second, MaxDelay: 10 * time.Second}

func TestRetryPolicyNext(t *testing.T) {
	t.Parallel()
	retryable := domain.Outcome{Kind: domain.OutcomeRetryable}

	tests := []struct {
		name    string
		attempt int
		outcome domain.Outcome
		jitter  float64
		want    domain.Transition
	}{
		{"success", 1, domain.Outcome{Kind: domain.OutcomeSuccess}, 0, domain.Transition{Status: domain.StatusSucceeded}},
		{"success on the last attempt", 4, domain.Outcome{Kind: domain.OutcomeSuccess}, 0, domain.Transition{Status: domain.StatusSucceeded}},
		{"permanent failure skips retries", 1, domain.Outcome{Kind: domain.OutcomePermanent}, 0, domain.Transition{Status: domain.StatusDead}},
		{"attempts exhausted", 4, retryable, 0, domain.Transition{Status: domain.StatusDead}},
		{"first retry, no jitter", 1, retryable, 0, domain.Transition{Status: domain.StatusPending, Delay: time.Second}},
		{"first retry, half jitter", 1, retryable, 0.5, domain.Transition{Status: domain.StatusPending, Delay: 1500 * time.Millisecond}},
		{"second retry doubles", 2, retryable, 0, domain.Transition{Status: domain.StatusPending, Delay: 2 * time.Second}},
		{
			"longer Retry-After wins", 1,
			domain.Outcome{Kind: domain.OutcomeThrottled, RetryAfter: 7 * time.Second}, 0,
			domain.Transition{Status: domain.StatusPending, Delay: 7 * time.Second},
		},
		{
			"shorter Retry-After does not shorten the backoff", 3,
			domain.Outcome{Kind: domain.OutcomeThrottled, RetryAfter: time.Millisecond}, 0,
			domain.Transition{Status: domain.StatusPending, Delay: 4 * time.Second},
		},
		{
			"absurd Retry-After is capped", 1,
			domain.Outcome{Kind: domain.OutcomeThrottled, RetryAfter: 24 * time.Hour}, 0,
			domain.Transition{Status: domain.StatusPending, Delay: 10 * time.Second},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := policy.Next(tt.attempt, tt.outcome, tt.jitter); got != tt.want {
				t.Errorf("Next = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Whatever the input, a retry is never immediate and never beyond the cap.
func FuzzRetryDelayStaysInBounds(f *testing.F) {
	f.Add(1, 0.0, int64(0))
	f.Add(1<<40, 0.999, int64(1<<62))
	f.Fuzz(func(t *testing.T, attempt int, jitter float64, retryAfter int64) {
		if attempt < 1 || !(jitter >= 0 && jitter < 1) {
			t.Skip()
		}
		p := policy
		p.MaxAttempts = attempt + 1
		if p.MaxAttempts < attempt {
			t.Skip() // integer overflow in the test itself
		}
		got := p.Next(attempt, domain.Outcome{Kind: domain.OutcomeRetryable, RetryAfter: time.Duration(retryAfter)}, jitter)
		if got.Status != domain.StatusPending || got.Delay < p.BaseDelay/2 || got.Delay > p.MaxDelay {
			t.Errorf("attempt %d jitter %v: %+v is out of bounds", attempt, jitter, got)
		}
	})
}
