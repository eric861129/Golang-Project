// Package breaker implements a circuit breaker for many independent targets.
package breaker

import (
	"sync"
	"time"
)

// Breaker tracks consecutive failures per key. Once a key reaches the
// threshold its circuit opens, and only one probe per cooldown is let through
// until a probe succeeds. It is safe for concurrent use.
type Breaker[K comparable] struct {
	threshold int
	cooldown  time.Duration

	mu       sync.Mutex
	circuits map[K]*circuit // keys without recent failures are absent
}

type circuit struct {
	failures int
	// nextProbe is set while the circuit is open. Letting a probe through
	// moves it one cooldown ahead, so a probe that never reports back delays
	// the next one but cannot leave the circuit stuck.
	nextProbe time.Time
}

// New returns a Breaker that opens after threshold consecutive failures.
func New[K comparable](threshold int, cooldown time.Duration) *Breaker[K] {
	return &Breaker[K]{threshold: threshold, cooldown: cooldown, circuits: make(map[K]*circuit)}
}

// Allow reports whether a call may proceed. When it may not, wait is the time
// until the next probe is due.
func (b *Breaker[K]) Allow(key K) (wait time.Duration, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	c, found := b.circuits[key]
	if !found || c.failures < b.threshold {
		return 0, true
	}
	now := time.Now()
	if wait := c.nextProbe.Sub(now); wait > 0 {
		return wait, false
	}
	c.nextProbe = now.Add(b.cooldown)
	return 0, true
}

// Success closes the circuit.
func (b *Breaker[K]) Success(key K) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.circuits, key)
}

// Failure records a failed call and opens the circuit at the threshold.
func (b *Breaker[K]) Failure(key K) {
	b.mu.Lock()
	defer b.mu.Unlock()

	c, found := b.circuits[key]
	if !found {
		c = &circuit{}
		b.circuits[key] = c
	}
	c.failures++
	if c.failures >= b.threshold {
		c.nextProbe = time.Now().Add(b.cooldown)
	}
}

// Open returns the open circuits. The value tells whether a probe is due.
func (b *Breaker[K]) Open() map[K]bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	open := make(map[K]bool)
	for key, c := range b.circuits {
		if c.failures >= b.threshold {
			open[key] = !c.nextProbe.After(now)
		}
	}
	return open
}
