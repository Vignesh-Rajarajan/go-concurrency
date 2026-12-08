package basics

import (
	"testing"

	"concurrency/internal/testkit"
)

const goroutines, perG = 8, 10_000

func TestIncrementConcurrently_safeCounters_neverLoseUpdates(t *testing.T) {
	counters := map[string]Counter{
		"mutex":   &MutexCounter{},
		"atomic":  &AtomicCounter{},
		"sharded": NewShardedCounter(8),
	}
	for name, c := range counters {
		t.Run(name, func(t *testing.T) {
			if got := IncrementConcurrently(c, goroutines, perG); got != goroutines*perG {
				t.Fatalf("got %d, want %d", got, goroutines*perG)
			}
		})
	}
}

func TestIncrementConcurrently_unsafeCounter_canLoseUpdates(t *testing.T) {
	if testkit.RaceEnabled {
		t.Skip("data race on purpose; the race detector would (correctly) fail this test")
	}
	got := IncrementConcurrently(&UnsafeCounter{}, goroutines, perG)
	// Losing updates is likely, not guaranteed, so we only assert the bound.
	if got > goroutines*perG {
		t.Fatalf("got %d, more than %d increments", got, goroutines*perG)
	}
	t.Logf("unsafe counter: %d of %d increments survived", got, goroutines*perG)
}

func TestIncrementConcurrently_singleGoroutine_unsafeIsFine(t *testing.T) {
	// Not shared = no race. Confinement is the cheapest fix of all.
	if got := IncrementConcurrently(&UnsafeCounter{}, 1, perG); got != perG {
		t.Fatalf("got %d, want %d", got, perG)
	}
}
