package breaker_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eric861129/Golang-Project/internal/breaker"
)

const (
	threshold = 3
	cooldown  = time.Minute
)

// fail records failures for the key "a".
func fail(b *breaker.Breaker[string], times int) {
	for range times {
		b.Failure("a")
	}
}

func TestOpensAtThresholdAndOnlyForThatKey(t *testing.T) {
	t.Parallel()
	b := breaker.New[string](threshold, cooldown)

	fail(b, threshold-1)
	if _, ok := b.Allow("a"); !ok {
		t.Fatal("opened below the threshold")
	}
	b.Failure("a")
	if wait, ok := b.Allow("a"); ok || wait <= 0 || wait > cooldown {
		t.Errorf("Allow = %v, %v; want a wait of at most %v", wait, ok, cooldown)
	}
	if _, ok := b.Allow("b"); !ok {
		t.Error("a failing key blocked another key")
	}
	if probeDue, open := b.Open()["a"]; len(b.Open()) != 1 || !open || probeDue {
		t.Errorf("Open = %v, want only a, without a probe due", b.Open())
	}
}

func TestSuccessResetsTheCount(t *testing.T) {
	t.Parallel()
	b := breaker.New[string](threshold, cooldown)
	fail(b, threshold-1)
	b.Success("a")
	fail(b, threshold-1)
	if _, ok := b.Allow("a"); !ok {
		t.Error("failures separated by a success were added up")
	}
}

func TestLetsOneProbeThroughPerCooldown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		b := breaker.New[string](threshold, cooldown)
		fail(b, threshold)
		time.Sleep(cooldown)
		if !b.Open()["a"] {
			t.Error("Open does not report the probe that is due")
		}

		var allowed atomic.Int32
		var wg sync.WaitGroup
		for range 50 {
			wg.Go(func() {
				if _, ok := b.Allow("a"); ok {
					allowed.Add(1)
				}
			})
		}
		wg.Wait()
		if got := allowed.Load(); got != 1 {
			t.Fatalf("%d concurrent calls got through, want 1 probe", got)
		}

		// The probe never reports back. The circuit must still recover.
		time.Sleep(cooldown)
		if _, ok := b.Allow("a"); !ok {
			t.Fatal("a lost probe left the circuit stuck")
		}
		b.Success("a")
		if _, ok := b.Allow("a"); !ok || len(b.Open()) != 0 {
			t.Error("a successful probe did not close the circuit")
		}
	})
}
