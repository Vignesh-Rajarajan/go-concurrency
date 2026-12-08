package primitives

import (
	"sync"
	"sync/atomic"
)

// PROBLEM   : Like NonReentrantLock, but the owner may lock again without deadlocking.
// PATTERN   : Monitor recipe plus a hold count.
// STATE     : owner, holdCount
// GUARD     : wait while owner != none and owner != me
// SIGNAL    : Signal when holdCount drops to 0
// PITFALL   : Go has NO reentrant mutex, on purpose. A mutex protects an invariant; if a function
//             already holding the lock calls one that locks again, the inner one may run while
//             the invariant is temporarily broken. The Go fix is to split the code into an
//             exported method that locks and an unexported "xxxLocked" helper that assumes the
//             lock is held.
//             There is no goroutine identity either, so the caller must pass an explicit Owner.
// FOLLOW-UP : This is why Java's `synchronized` is reentrant: a synchronized method may call
//             another synchronized method on the same object.

// Owner identifies a lock holder. Go cannot tell goroutines apart, so callers carry one.
type Owner uint64

var nextOwner atomic.Uint64

func NewOwner() Owner { return Owner(nextOwner.Add(1)) }

type ReentrantLock struct {
	mu        sync.Mutex
	cond      *sync.Cond
	owner     Owner // 0 = free; guarded by mu
	holdCount int
}

func NewReentrantLock() *ReentrantLock {
	l := &ReentrantLock{}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *ReentrantLock) Lock(me Owner) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.owner != 0 && l.owner != me {
		l.cond.Wait()
	}
	l.owner = me
	l.holdCount++
}

func (l *ReentrantLock) Unlock(me Owner) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.owner != me {
		panic("unlock by non-owner")
	}
	l.holdCount--
	if l.holdCount == 0 {
		l.owner = 0
		l.cond.Signal()
	}
}

func (l *ReentrantLock) HoldCount(me Owner) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.owner != me {
		return 0
	}
	return l.holdCount
}
