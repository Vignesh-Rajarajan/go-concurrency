package basics

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"concurrency/internal/testkit"
)

func TestRequestID_eachGoroutineSeesItsOwnValue(t *testing.T) {
	var got sync.Map
	var tasks []func()
	for i := range 20 {
		id := fmt.Sprintf("req-%d", i)
		tasks = append(tasks, func() {
			ctx := WithRequestID(context.Background(), id)
			v, _ := RequestIDFrom(ctx)
			got.Store(id, v)
		})
	}
	testkit.RunConcurrently(t, tasks...)
	got.Range(func(k, v any) bool {
		if k != v {
			t.Errorf("goroutine for %v saw %v", k, v)
		}
		return true
	})
}

func TestRequestID_missing_reportsNotOK(t *testing.T) {
	if _, ok := RequestIDFrom(context.Background()); ok {
		t.Fatal("no id was set")
	}
}

func TestPerWorkerTotals_confinedCountersNeedNoLock(t *testing.T) {
	for w, total := range PerWorkerTotals(8, 1000) {
		if total != 1000 {
			t.Fatalf("worker %d counted %d", w, total)
		}
	}
}

func TestRender_concurrentCalls_noStaleDataFromPool(t *testing.T) {
	var tasks []func()
	var bad sync.Map
	for i := range 50 {
		n := i%5 + 1
		tasks = append(tasks, func() {
			got := Render(n)
			if strings.Count(got, "item-") != n {
				bad.Store(n, got)
			}
		})
	}
	testkit.RunConcurrently(t, tasks...)
	bad.Range(func(k, v any) bool {
		t.Errorf("Render(%v) = %q", k, v)
		return true
	})
}
