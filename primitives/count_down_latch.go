package primitives

import (
	"context"
	"sync"
)

// PROBLEM   : Let one or more goroutines wait until N events have happened. Used once.
// PATTERN   : STATE = count; GUARD = count > 0; SIGNAL = CLOSE A CHANNEL when it hits 0.
//
//	Closing a channel is Go's one-shot broadcast: every current AND future receiver
//	returns immediately. That is exactly a latch, and unlike sync.Cond it works with
//	select, so Wait can take a context.
//
// PITFALL   : Closing a channel twice panics. The count guard (only the transition 1 -> 0
//
//	closes) makes it happen exactly once.
//
// FOLLOW-UP : sync.WaitGroup is Go's built-in latch (Add/Done/Wait), but it cannot time out,
//
//	and Add must happen before Wait starts. Latch vs barrier: a latch is ONE-SHOT and
//	the goroutines that count down do not wait. A CyclicBarrier is REUSABLE and
//	every party waits for the others.
type CountDownLatch struct {
	mu    sync.Mutex
	count int // guarded by mu
	done  chan struct{}
}

func NewCountDownLatch(count int) *CountDownLatch {
	if count < 0 {
		panic("count < 0")
	}
	l := &CountDownLatch{count: count, done: make(chan struct{})}
	if count == 0 {
		close(l.done)
	}
	return l
}

// Wait blocks until the count reaches zero or ctx is done.
func (l *CountDownLatch) Wait(ctx context.Context) error {
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done returns a channel that is closed when the count reaches zero (for use in a select).
func (l *CountDownLatch) Done() <-chan struct{} { return l.done }

func (l *CountDownLatch) CountDown() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.count == 0 {
		return
	}
	l.count--
	if l.count == 0 {
		close(l.done)
	}
}

func (l *CountDownLatch) Count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}
