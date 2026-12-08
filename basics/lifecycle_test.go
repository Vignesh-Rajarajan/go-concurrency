package basics

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

func TestRanOnNewGoroutine_goKeyword_runsElsewhere(t *testing.T) {
	if !RanOnNewGoroutine(true) {
		t.Fatal("`go f()` must run f on a new goroutine")
	}
}

func TestRanOnNewGoroutine_plainCall_runsOnCaller(t *testing.T) {
	if RanOnNewGoroutine(false) {
		t.Fatal("f() is just a function call on the caller's goroutine")
	}
}

func TestSleepUntilCancelled_cancel_returnsWrappedContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	started := make(chan struct{})
	var err error
	done := testkit.Go(func() { err = SleepUntilCancelled(ctx, started) })

	<-started
	testkit.AssertBlocked(t, done, "sleeper must wait for cancellation")
	cancel()
	testkit.AwaitDone(t, done, "sleeper must stop on cancel")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want it to wrap context.Canceled", err)
	}
}

func TestStart_join_waitsForBody(t *testing.T) {
	release := make(chan struct{})
	var finished atomic.Bool
	join := Start(func() {
		<-release
		finished.Store(true)
	})
	joined := testkit.Go(join)
	testkit.AssertBlocked(t, joined, "join must wait while the body runs")
	close(release)
	testkit.AwaitDone(t, joined, "join must return once the body is done")
	if !finished.Load() {
		t.Fatal("join returned before the body finished")
	}
}

func TestStartTicker_cancel_goroutineExits(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var ticks atomic.Int32
	stopped := StartTicker(ctx, time.Millisecond, func() { ticks.Add(1) })
	testkit.Eventually(t, func() bool { return ticks.Load() >= 3 }, "ticker should tick")
	cancel()
	testkit.AwaitDone(t, stopped, "ticker goroutine leaked")
}
