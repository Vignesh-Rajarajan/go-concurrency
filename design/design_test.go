package design

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

// --- AsyncToSync ---

func TestExecuteAndWait_returnsOnlyAfterCallback(t *testing.T) {
	var ran atomic.Bool
	ExecuteAndWait(Delayed(30*time.Millisecond), func() { ran.Store(true) })
	if !ran.Load() {
		t.Fatal("returned before the callback ran")
	}
}

func TestExecuteAndWait_callbackFinishesFirst_noLostWakeup(t *testing.T) {
	inline := AsyncExecutor(func(cb func()) { cb() }) // done before we even start waiting
	done := testkit.Go(func() { ExecuteAndWait(inline, func() {}) })
	testkit.AwaitDone(t, done, "a closed channel remembers the signal")
}

func TestExecuteAndWaitCtx_slowCallback_timesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := ExecuteAndWaitCtx(ctx, Delayed(time.Second), func() {})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

// --- BankAccount ---

func TestBankAccount_withdrawWaitsForDeposit(t *testing.T) {
	a := NewBankAccount(10)
	done := testkit.Go(func() { _ = a.Withdraw(context.Background(), 50) })
	testkit.AssertBlocked(t, done, "not enough money yet")
	_ = a.Deposit(30)
	testkit.AssertBlocked(t, done, "40 is still not enough")
	_ = a.Deposit(30)
	testkit.AwaitDone(t, done, "70 covers 50")
	if a.Balance() != 20 {
		t.Fatalf("balance %d", a.Balance())
	}
}

func TestBankAccount_depositWakesEveryWaiterThatCanProceed(t *testing.T) {
	a := NewBankAccount(0)
	big := testkit.Go(func() { _ = a.Withdraw(context.Background(), 100) })
	small1 := testkit.Go(func() { _ = a.Withdraw(context.Background(), 10) })
	small2 := testkit.Go(func() { _ = a.Withdraw(context.Background(), 10) })
	testkit.AssertBlocked(t, small1, "empty account")
	_ = a.Deposit(20) // must wake BOTH small waiters, not just one random waiter
	testkit.AwaitDone(t, small1, "10 available")
	testkit.AwaitDone(t, small2, "10 available")
	testkit.AssertBlocked(t, big, "100 not available")
	_ = a.Deposit(100)
	testkit.AwaitDone(t, big, "100 available")
}

func TestBankAccount_withdrawTimeout_balanceUnchanged(t *testing.T) {
	a := NewBankAccount(5)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := a.Withdraw(ctx, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if a.Balance() != 5 {
		t.Fatalf("balance %d", a.Balance())
	}
}

func TestBankAccount_concurrentDepositsAndWithdrawals_conserveMoney(t *testing.T) {
	a := NewBankAccount(0)
	var tasks []func()
	for range 50 {
		tasks = append(tasks,
			func() { _ = a.Deposit(7) },
			func() { _ = a.Withdraw(context.Background(), 5) })
	}
	testkit.RunConcurrently(t, tasks...)
	if a.Balance() != 50*2 {
		t.Fatalf("balance %d", a.Balance())
	}
}

func TestBankAccount_invalidAmounts_rejected(t *testing.T) {
	a := NewBankAccount(0)
	if a.Deposit(0) != ErrInvalidAmount || a.Withdraw(context.Background(), -1) != ErrInvalidAmount {
		t.Fatal("non-positive amounts must be rejected")
	}
}

// --- DeferredCallbackExecutor ---

func TestDeferredCallbackExecutor_runsInDeadlineOrderNotRegistrationOrder(t *testing.T) {
	e := NewDeferredCallbackExecutor()
	defer e.Shutdown()
	var order testkit.Recorder[string]
	ms := time.Millisecond
	_ = e.Register(150*ms, func() { order.Add("slow") })
	_ = e.Register(100*ms, func() { order.Add("medium") })
	_ = e.Register(10*ms, func() { order.Add("fast") }) // earlier than the one the worker sleeps on
	testkit.Eventually(t, func() bool { return order.Len() == 3 }, "all callbacks run")
	if got := order.Items(); !slices.Equal(got, []string{"fast", "medium", "slow"}) {
		t.Fatalf("got %v", got)
	}
}

func TestDeferredCallbackExecutor_doesNotRunEarly(t *testing.T) {
	e := NewDeferredCallbackExecutor()
	defer e.Shutdown()
	start := time.Now()
	ranAt := make(chan time.Duration, 1)
	_ = e.Register(60*time.Millisecond, func() { ranAt <- time.Since(start) })
	select {
	case d := <-ranAt:
		if d < 60*time.Millisecond {
			t.Fatalf("ran after %v, before its deadline", d)
		}
	case <-time.After(testkit.Timeout):
		t.Fatal("callback never ran")
	}
}

func TestDeferredCallbackExecutor_panickingCallback_executorSurvives(t *testing.T) {
	e := NewDeferredCallbackExecutor()
	defer e.Shutdown()
	ran := make(chan struct{})
	_ = e.Register(0, func() { panic("bad callback") })
	_ = e.Register(5*time.Millisecond, func() { close(ran) })
	testkit.AwaitDone(t, ran, "executor must keep running after a panic")
}

func TestDeferredCallbackExecutor_shutdown_rejectsNewWork(t *testing.T) {
	e := NewDeferredCallbackExecutor()
	done := testkit.Go(e.Shutdown)
	testkit.AwaitDone(t, done, "shutdown must stop the worker")
	if err := e.Register(0, func() {}); !errors.Is(err, ErrShutdown) {
		t.Fatalf("err = %v", err)
	}
}

// --- HitCounter ---

type fakeClock struct{ now atomic.Int64 }

func (c *fakeClock) seconds() int64 { return c.now.Load() }

func TestHitCounter_countsOnlyTheWindow(t *testing.T) {
	clk := &fakeClock{}
	h := NewHitCounter(300, clk.seconds)
	clk.now.Store(1)
	h.Hit()
	clk.now.Store(2)
	h.Hit()
	clk.now.Store(3)
	h.Hit()
	if h.Hits() != 3 {
		t.Fatalf("hits %d", h.Hits())
	}
	clk.now.Store(300)
	h.Hit()
	if h.Hits() != 4 {
		t.Fatalf("at 300: hits %d", h.Hits())
	}
	clk.now.Store(301) // the hit at second 1 has left the window
	if h.Hits() != 3 {
		t.Fatalf("at 301: hits %d", h.Hits())
	}
	clk.now.Store(301 + 300) // the slot for second 1 gets reused, not added to
	h.Hit()
	if h.Hits() != 1 {
		t.Fatalf("after a full window: hits %d", h.Hits())
	}
}

func TestHitCounter_concurrentHits_noneLost(t *testing.T) {
	clk := &fakeClock{}
	clk.now.Store(42)
	h := NewHitCounter(60, clk.seconds)
	var tasks []func()
	for range 20 {
		tasks = append(tasks, func() {
			for range 500 {
				h.Hit()
			}
		})
	}
	testkit.RunConcurrently(t, tasks...)
	if h.Hits() != 20*500 {
		t.Fatalf("hits %d", h.Hits())
	}
}

// --- TokenBucket ---

type fakeNanos struct{ now atomic.Int64 }

func (c *fakeNanos) nanos() int64            { return c.now.Load() }
func (c *fakeNanos) advance(d time.Duration) { c.now.Add(int64(d)) }

func TestTokenBucket_burstThenRefillAtRate(t *testing.T) {
	clk := &fakeNanos{}
	b := NewTokenBucket(3, 2, clk.nanos) // burst 3, 2 tokens per second
	for i := range 3 {
		if !b.TryAcquire() {
			t.Fatalf("burst token %d denied", i)
		}
	}
	if b.TryAcquire() {
		t.Fatal("bucket should be empty")
	}
	clk.advance(500 * time.Millisecond) // +1 token
	if !b.TryAcquire() || b.TryAcquire() {
		t.Fatal("exactly one token after 500ms")
	}
	clk.advance(time.Hour) // refill is capped at capacity
	if b.Available() != 3 {
		t.Fatalf("available %v, want capped at 3", b.Available())
	}
}

func TestTokenBucket_concurrentTryAcquire_neverOverspends(t *testing.T) {
	clk := &fakeNanos{}
	b := NewTokenBucket(10, 1, clk.nanos)
	var granted atomic.Int32
	var tasks []func()
	for range 100 {
		tasks = append(tasks, func() {
			if b.TryAcquire() {
				granted.Add(1)
			}
		})
	}
	testkit.RunConcurrently(t, tasks...)
	if granted.Load() != 10 {
		t.Fatalf("granted %d, want exactly 10", granted.Load())
	}
}

func TestTokenBucket_acquireWaitsForRefill_realClock(t *testing.T) {
	b := NewTokenBucket(1, 50, RealNanoClock) // one token every 20ms
	start := time.Now()
	for range 3 {
		if err := b.Acquire(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed < 35*time.Millisecond {
		t.Fatalf("3 tokens in %v; the 2nd and 3rd must wait ~20ms each", elapsed)
	}
}

func TestTokenBucket_acquireCancelled(t *testing.T) {
	b := NewTokenBucket(1, 0.001, RealNanoClock) // effectively never refills
	b.TryAcquire()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := b.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}
