package basics

import (
	"context"
	"math/rand/v2"
	"time"
)

// PROBLEM   : Transfer money between two accounts, each guarded by its own lock.
// PATTERN   : Avoid deadlock when you must hold more than one lock.
// STATE     : each account's balance, guarded by that account's lock
// GUARD     : hold both locks before moving money
// SIGNAL    : none
// PITFALL   : Goroutine 1 runs transfer(A,B) and goroutine 2 runs transfer(B,A). Each takes its
//             first lock and waits forever for the second. All 4 Coffman conditions hold: mutual
//             exclusion, hold-and-wait, no preemption, circular wait.
// FIX       : Break circular wait with a GLOBAL LOCK ORDER (lock the lower id first), or break
//             hold-and-wait with TryLock + timeout + back off and retry.
// FOLLOW-UP : Detection in Go: the runtime only reports "fatal error: all goroutines are asleep
//             - deadlock!" when EVERY goroutine is blocked. A partial deadlock (2 of 1000
//             goroutines stuck) is silent. Find it with a goroutine dump: SIGQUIT, or
//             net/http/pprof at /debug/pprof/goroutine?debug=2. TryLock can livelock, so add
//             random jitter to the backoff.
//
// JAVA -> GO: sync.Mutex cannot be interrupted (no lockInterruptibly). Here each account's lock
// is a channel with capacity 1 (send = lock, receive = unlock), so waiting for it can be
// combined with ctx.Done() in a select. That is how the deadlock test recovers.

type Account struct {
	ID      int
	lock    chan struct{} // capacity 1: a mutex that works with select
	balance int64         // guarded by lock
}

func NewAccount(id int, balance int64) *Account {
	return &Account{ID: id, lock: make(chan struct{}, 1), balance: balance}
}

func (a *Account) acquire(ctx context.Context) error {
	select {
	case a.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *Account) tryAcquire() bool {
	select {
	case a.lock <- struct{}{}:
		return true
	default:
		return false
	}
}

func (a *Account) release() { <-a.lock }

func (a *Account) Balance() int64 {
	_ = a.acquire(context.Background())
	defer a.release()
	return a.balance
}

// TransferNaive is BROKEN: it locks in argument order. betweenLocks runs while only the first
// lock is held; tests use it to force the deadly interleaving. ctx lets the test recover.
func TransferNaive(ctx context.Context, from, to *Account, amount int64, betweenLocks func()) error {
	if err := from.acquire(ctx); err != nil {
		return err
	}
	defer from.release()
	betweenLocks()
	if err := to.acquire(ctx); err != nil {
		return err
	}
	defer to.release()
	move(from, to, amount)
	return nil
}

// TransferOrdered is FIX 1: everyone takes locks in the same global order (by ID), so a cycle
// cannot form.
func TransferOrdered(from, to *Account, amount int64) {
	if from == to {
		return // the same lock twice would deadlock: channel locks are not reentrant
	}
	first, second := from, to
	if to.ID < from.ID {
		first, second = to, from
	}
	_ = first.acquire(context.Background())
	defer first.release()
	_ = second.acquire(context.Background())
	defer second.release()
	move(from, to, amount)
}

// TransferTryLock is FIX 2: never wait while holding a lock. It returns false if it could not
// take both locks before the timeout.
func TransferTryLock(from, to *Account, amount int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if from.tryAcquire() {
			if to.tryAcquire() {
				move(from, to, amount)
				to.release()
				from.release()
				return true
			}
			from.release() // give back what we hold: this breaks hold-and-wait
		}
		time.Sleep(time.Duration(rand.IntN(1000)) * time.Microsecond) // jitter: avoids livelock
	}
	return false
}

func move(from, to *Account, amount int64) {
	from.balance -= amount
	to.balance += amount
}
