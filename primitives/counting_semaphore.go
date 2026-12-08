package primitives

import (
	"context"
	"sync"
)

// PROBLEM   : Build a semaphore with at most maxPermits permits.
// PATTERN   : Monitor recipe. STATE = available; GUARD = available == 0; SIGNAL on release.
// PITFALL   : Forgetting to cap Release (Java's Semaphore does NOT cap; it lets permits grow).
// FOLLOW-UP : In Go the idiomatic semaphore is a BUFFERED CHANNEL (ChanSemaphore below):
//             send = acquire, receive = release, capacity = permits, and the capacity is the
//             cap for free. It also works with select, so Acquire can honour a context.
//             golang.org/x/sync/semaphore.Weighted supports acquiring n permits at once.
//             Used for concurrency limits (connection pools, bulkheads, "at most 10 fetches").

// CountingSemaphore is the monitor version, a direct port of the Java class.
type CountingSemaphore struct {
	mu         sync.Mutex
	cond       *sync.Cond
	maxPermits int
	available  int // guarded by mu
}

func NewCountingSemaphore(maxPermits int) *CountingSemaphore {
	if maxPermits < 1 {
		panic("maxPermits must be >= 1")
	}
	s := &CountingSemaphore{maxPermits: maxPermits, available: maxPermits}
	s.cond = sync.NewCond(&s.mu)
	return s
}

func (s *CountingSemaphore) Acquire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.available == 0 {
		s.cond.Wait()
	}
	s.available--
}

func (s *CountingSemaphore) TryAcquire() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.available == 0 {
		return false
	}
	s.available--
	return true
}

func (s *CountingSemaphore) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.available == s.maxPermits {
		panic("release without matching acquire")
	}
	s.available++
	s.cond.Signal() // every waiter wants "one permit", so waking one is enough
}

func (s *CountingSemaphore) Available() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.available
}

// ChanSemaphore is the idiomatic Go version.
type ChanSemaphore chan struct{}

func NewChanSemaphore(permits int) ChanSemaphore { return make(ChanSemaphore, permits) }

// Acquire waits for a permit or for ctx to be done.
func (s ChanSemaphore) Acquire(ctx context.Context) error {
	select {
	case s <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s ChanSemaphore) TryAcquire() bool {
	select {
	case s <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s ChanSemaphore) Release() {
	select {
	case <-s:
	default:
		panic("release without matching acquire")
	}
}

func (s ChanSemaphore) Available() int { return cap(s) - len(s) }
