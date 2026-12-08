// Package sema is a JDK-style counting semaphore: no upper bound, Release(n) never blocks,
// and Acquire can be cancelled with a context.
//
// Go has no Semaphore in the standard library. The usual options are:
//   - a buffered channel (send = acquire, receive = release); simple, but the capacity is fixed
//     and a "release before acquire" pattern (permits starting at 0) needs the reverse mapping;
//   - golang.org/x/sync/semaphore.Weighted; good, but it is an external module.
//
// This one is built with the "close-a-channel to broadcast" trick: waiters select on the
// current channel; Release closes it (waking all of them) and installs a fresh one.
// Unlike sync.Cond, a channel wait can be combined with ctx.Done() in a select.
package sema

import (
	"context"
	"sync"
)

type Semaphore struct {
	mu      sync.Mutex
	permits int
	changed chan struct{} // closed and replaced on every Release
}

func New(permits int) *Semaphore {
	return &Semaphore{permits: permits, changed: make(chan struct{})}
}

// Acquire takes n permits, waiting until they are available or ctx is done.
func (s *Semaphore) Acquire(ctx context.Context, n int) error {
	for {
		s.mu.Lock()
		if s.permits >= n {
			s.permits -= n
			s.mu.Unlock()
			return nil
		}
		changed := s.changed // read under the lock, so we cannot miss a Release
		s.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Release returns n permits and wakes every waiter (each re-checks its own guard).
func (s *Semaphore) Release(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.permits += n
	close(s.changed)
	s.changed = make(chan struct{})
}
