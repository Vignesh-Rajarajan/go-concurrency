package basics

import (
	"sync"
	"sync/atomic"
	"testing"

	"concurrency/internal/testkit"
)

func getConcurrently[T any](t *testing.T, n int, get func() *T) []*T {
	t.Helper()
	results := make([]*T, n)
	var tasks []func()
	for i := range n {
		tasks = append(tasks, func() { results[i] = get() })
	}
	testkit.RunConcurrently(t, tasks...)
	return results
}

func assertAllSame[T any](t *testing.T, results []*T) {
	t.Helper()
	for _, r := range results {
		if r != results[0] {
			t.Fatal("got more than one instance")
		}
	}
}

func TestEagerConfig_alwaysSameInstance(t *testing.T) {
	assertAllSame(t, getConcurrently(t, 50, EagerConfig))
}

func TestOnceConfig_alwaysSameInstance(t *testing.T) {
	assertAllSame(t, getConcurrently(t, 50, OnceConfig))
}

func TestOnceValue_manyGoroutines_constructsOnce(t *testing.T) {
	var built atomic.Int32
	get := sync.OnceValue(func() *Config { built.Add(1); return &Config{} })
	assertAllSame(t, getConcurrently(t, 100, get))
	if built.Load() != 1 {
		t.Fatalf("constructed %d times", built.Load())
	}
}

func TestDoubleChecked_manyGoroutines_constructsOnce(t *testing.T) {
	var built atomic.Int32
	d := &DoubleChecked[Config]{New: func() *Config { built.Add(1); return &Config{} }}
	assertAllSame(t, getConcurrently(t, 100, d.Get))
	if built.Load() != 1 {
		t.Fatalf("constructed %d times", built.Load())
	}
}

func TestNaiveLazy_twoGoroutinesInsideNew_constructsTwice(t *testing.T) {
	if testkit.RaceEnabled {
		t.Skip("data race on purpose; the race detector would (correctly) fail this test")
	}
	// New only returns once BOTH goroutines are inside it, so the result is deterministic:
	// neither can have stored v before the other checked it.
	var inside sync.WaitGroup
	inside.Add(2)
	var built atomic.Int32
	l := &NaiveLazy[Config]{New: func() *Config {
		built.Add(1)
		inside.Done()
		inside.Wait()
		return &Config{}
	}}
	testkit.RunConcurrently(t, func() { l.Get() }, func() { l.Get() })
	if built.Load() != 2 {
		t.Fatalf("constructed %d times, want 2 (the race)", built.Load())
	}
}
