// Package testkit is the Go version of ConcurrencyTestKit: Arrange -> Race -> Assert.
//
//   - RunConcurrently releases every task through a start gate at the same instant and
//     fails with "deadlock or missed signal?" if they do not all finish in time.
//   - Go starts a goroutine and returns a done channel, so a test can prove that something
//     is still blocked (AssertBlocked) and later that it finished (AwaitDone).
//   - Recorder is a thread-safe list for recording the order of events.
//
// Rule: never call t.Fatal from a goroutine the test did not start itself. Tasks record
// what happened; the test goroutine asserts.
package testkit

import (
	"sync"
	"testing"
	"time"
)

// Timeout is how long a test waits before it declares a deadlock.
const Timeout = 5 * time.Second

// BlockedWindow is how long AssertBlocked watches a goroutine to make sure it does not finish.
const BlockedWindow = 50 * time.Millisecond

// RunConcurrently starts every task, releases them together, and waits for all of them.
func RunConcurrently(t testing.TB, tasks ...func()) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(len(tasks))
	for _, task := range tasks {
		go func() {
			defer wg.Done()
			<-start
			task()
		}()
	}
	close(start) // closing a channel wakes every receiver at once: a start gate
	AwaitDone(t, WaitChan(&wg), "deadlock or missed signal?")
}

// Go runs fn on a new goroutine and returns a channel that is closed when fn returns.
func Go(fn func()) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return done
}

// WaitChan turns wg.Wait() into a channel so it can be used in a select with a timeout.
func WaitChan(wg *sync.WaitGroup) <-chan struct{} {
	return Go(wg.Wait)
}

// AwaitDone fails the test if done is not closed within Timeout.
func AwaitDone(t testing.TB, done <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(Timeout):
		t.Fatalf("timed out after %v: %s", Timeout, msg)
	}
}

// AssertBlocked fails the test if done is closed within BlockedWindow.
// Go cannot inspect a goroutine's state (Java's Thread.getState), so "still blocked after a
// short window" is the best available evidence. It can pass wrongly, never fail wrongly.
func AssertBlocked(t testing.TB, done <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-done:
		t.Fatalf("expected goroutine to be blocked, but it finished: %s", msg)
	case <-time.After(BlockedWindow):
	}
}

// Eventually polls cond until it is true, or fails after Timeout.
func Eventually(t testing.TB, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(Timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met after %v: %s", Timeout, msg)
		}
		time.Sleep(time.Millisecond)
	}
}

// Recorder is a mutex-protected slice. Use it to record events from many goroutines.
type Recorder[T any] struct {
	mu    sync.Mutex
	items []T
}

func (r *Recorder[T]) Add(v T) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, v)
}

// Items returns a copy, so the caller can read it without holding the lock.
func (r *Recorder[T]) Items() []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.items...)
}

func (r *Recorder[T]) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.items)
}
