package basics

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

func TestSumAsync_returnsGaussSum(t *testing.T) {
	r := <-SumAsync(100)
	if r.Err != nil || r.Value != 5050 {
		t.Fatalf("got %+v, want 5050", r)
	}
}

func TestFailingTask_errorArrivesThroughResult(t *testing.T) {
	r := <-FailingTask("boom")
	if r.Err == nil || !strings.Contains(r.Err.Error(), "boom") {
		t.Fatalf("got %+v", r)
	}
}

func TestPanickingTask_panicBecomesError(t *testing.T) {
	r := <-PanickingTask("kaboom")
	if r.Err == nil || !strings.Contains(r.Err.Error(), "kaboom") {
		t.Fatalf("got %+v", r)
	}
}

func TestCompletionOrder_returnsFastestFirst(t *testing.T) {
	ms := time.Millisecond
	got := CompletionOrder([]time.Duration{300 * ms, 10 * ms, 150 * ms})
	if want := []int{1, 2, 0}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestCombine_bothSucceed_merges(t *testing.T) {
	got, err := Combine(context.Background(),
		func(context.Context) (int, error) { return 2, nil },
		func(context.Context) (string, error) { return "x", nil },
		func(n int, s string) string { return strings.Repeat(s, n) })
	if err != nil || got != "xx" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestCombine_oneFails_cancelsTheOther(t *testing.T) {
	var otherCancelled atomic.Bool
	_, err := Combine(context.Background(),
		func(context.Context) (int, error) { return 0, errors.New("left failed") },
		func(ctx context.Context) (int, error) {
			<-ctx.Done() // would block forever without cancellation
			otherCancelled.Store(true)
			return 0, ctx.Err()
		},
		func(a, b int) int { return a + b })
	if err == nil || err.Error() != "left failed" {
		t.Fatalf("err = %v", err)
	}
	testkit.Eventually(t, otherCancelled.Load, "the slow side must be cancelled")
}

func TestPool_runsEveryTaskAndShutdownWaits(t *testing.T) {
	p := NewPool(4, 16)
	var ran atomic.Int32
	for range 100 {
		p.Submit(func() { ran.Add(1) })
	}
	p.Shutdown()
	if ran.Load() != 100 {
		t.Fatalf("ran %d tasks, want 100", ran.Load())
	}
}

func TestPool_fullQueue_trySubmitRejects(t *testing.T) {
	p := NewPool(1, 1)
	release := make(chan struct{})
	started := make(chan struct{})
	p.Submit(func() { close(started); <-release }) // occupies the only worker
	<-started
	if !p.TrySubmit(func() {}) { // fills the only queue slot
		t.Fatal("queue slot should be free")
	}
	if p.TrySubmit(func() {}) {
		t.Fatal("queue is full; TrySubmit must reject")
	}
	close(release)
	p.Shutdown()
}
