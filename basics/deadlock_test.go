package basics

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

func TestTransferNaive_oppositeDirections_deadlocks(t *testing.T) {
	a, b := NewAccount(1, 100), NewAccount(2, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Both goroutines must hold their first lock before either asks for its second.
	var bothHoldFirst sync.WaitGroup
	bothHoldFirst.Add(2)
	between := func() { bothHoldFirst.Done(); bothHoldFirst.Wait() }

	var errAB, errBA error
	testkit.RunConcurrently(t,
		func() { errAB = TransferNaive(ctx, a, b, 10, between) },
		func() { errBA = TransferNaive(ctx, b, a, 10, between) },
	)
	if !errors.Is(errAB, context.DeadlineExceeded) || !errors.Is(errBA, context.DeadlineExceeded) {
		t.Fatalf("expected both transfers to be stuck until the deadline, got %v and %v", errAB, errBA)
	}
	if a.Balance() != 100 || b.Balance() != 100 {
		t.Fatalf("no money should have moved: a=%d b=%d", a.Balance(), b.Balance())
	}
}

func TestTransferOrdered_manyOppositeTransfers_finishAndConserveMoney(t *testing.T) {
	a, b := NewAccount(1, 1000), NewAccount(2, 1000)
	var tasks []func()
	for range 50 {
		tasks = append(tasks,
			func() { TransferOrdered(a, b, 3) },
			func() { TransferOrdered(b, a, 5) },
		)
	}
	testkit.RunConcurrently(t, tasks...)
	if a.Balance() != 1000+50*2 || b.Balance() != 1000-50*2 {
		t.Fatalf("a=%d b=%d", a.Balance(), b.Balance())
	}
}

func TestTransferOrdered_sameAccount_isNoOp(t *testing.T) {
	a := NewAccount(1, 10)
	done := testkit.Go(func() { TransferOrdered(a, a, 5) })
	testkit.AwaitDone(t, done, "self-transfer must not self-deadlock")
	if a.Balance() != 10 {
		t.Fatalf("balance %d", a.Balance())
	}
}

func TestTransferTryLock_oppositeDirections_allSucceed(t *testing.T) {
	a, b := NewAccount(1, 1000), NewAccount(2, 1000)
	var mu sync.Mutex
	failures := 0
	try := func(from, to *Account) func() {
		return func() {
			if !TransferTryLock(from, to, 1, 2*time.Second) {
				mu.Lock()
				failures++
				mu.Unlock()
			}
		}
	}
	var tasks []func()
	for range 20 {
		tasks = append(tasks, try(a, b), try(b, a))
	}
	testkit.RunConcurrently(t, tasks...)
	if failures != 0 {
		t.Fatalf("%d transfers timed out", failures)
	}
	if a.Balance()+b.Balance() != 2000 {
		t.Fatalf("money not conserved: %d", a.Balance()+b.Balance())
	}
}

func TestTransferTryLock_lockHeldElsewhere_timesOut(t *testing.T) {
	a, b := NewAccount(1, 100), NewAccount(2, 100)
	_ = b.acquire(context.Background()) // someone else holds b
	defer b.release()
	if TransferTryLock(a, b, 10, 20*time.Millisecond) {
		t.Fatal("transfer should have given up")
	}
	if !a.tryAcquire() {
		t.Fatal("TryLock must release the first lock when it gives up")
	}
	a.release()
}
