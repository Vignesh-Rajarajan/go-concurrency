package producerconsumer

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

type blockingQueue interface {
	put(int)
	take() int
	size() int
}

type bq struct{ q *BoundedQueue[int] }

func (b bq) put(v int) { b.q.Enqueue(v) }
func (b bq) take() int { return b.q.Dequeue() }
func (b bq) size() int { return b.q.Size() }

type tq struct{ q *TwoCondQueue[int] }

func (b tq) put(v int) { b.q.Put(v) }
func (b tq) take() int { return b.q.Take() }
func (b tq) size() int { return b.q.Size() }

type cq struct{ q *ChanQueue[int] }

func (b cq) put(v int) { _ = b.q.Put(context.Background(), v) }
func (b cq) take() int { v, _ := b.q.Take(context.Background()); return v }
func (b cq) size() int { return b.q.Size() }

func queues(capacity int) map[string]blockingQueue {
	return map[string]blockingQueue{
		"monitor":  bq{NewBoundedQueue[int](capacity)},
		"twoConds": tq{NewTwoCondQueue[int](capacity)},
		"channel":  cq{NewChanQueue[int](capacity)},
	}
}

func TestQueues_fifoOrderSingleGoroutine(t *testing.T) {
	for name, q := range queues(3) {
		t.Run(name, func(t *testing.T) {
			for i := range 3 {
				q.put(i)
			}
			for i := range 3 {
				if got := q.take(); got != i {
					t.Fatalf("got %d, want %d", got, i)
				}
			}
		})
	}
}

func TestQueues_full_putBlocksUntilTake(t *testing.T) {
	for name, q := range queues(1) {
		t.Run(name, func(t *testing.T) {
			q.put(1)
			done := testkit.Go(func() { q.put(2) })
			testkit.AssertBlocked(t, done, "put must wait while full")
			if q.take() != 1 {
				t.Fatal("wrong item")
			}
			testkit.AwaitDone(t, done, "put should proceed after take")
		})
	}
}

func TestQueues_empty_takeBlocksUntilPut(t *testing.T) {
	for name, q := range queues(2) {
		t.Run(name, func(t *testing.T) {
			var got int
			done := testkit.Go(func() { got = q.take() })
			testkit.AssertBlocked(t, done, "take must wait while empty")
			q.put(42)
			testkit.AwaitDone(t, done, "take should get the item")
			if got != 42 {
				t.Fatalf("got %d", got)
			}
		})
	}
}

func TestQueues_manyProducersAndConsumers_everyItemExactlyOnce(t *testing.T) {
	const producers, consumers, perProducer = 4, 4, 500
	for name, q := range queues(5) {
		t.Run(name, func(t *testing.T) {
			var got testkit.Recorder[int]
			var tasks []func()
			for p := range producers {
				tasks = append(tasks, func() {
					for i := range perProducer {
						q.put(p*perProducer + i)
					}
				})
			}
			for range consumers {
				tasks = append(tasks, func() {
					for range producers * perProducer / consumers {
						got.Add(q.take())
					}
				})
			}
			testkit.RunConcurrently(t, tasks...)
			items := got.Items()
			slices.Sort(items)
			for i, v := range items {
				if v != i {
					t.Fatalf("missing or duplicate item near %d", i)
				}
			}
			if q.size() != 0 {
				t.Fatalf("size %d", q.size())
			}
		})
	}
}

func TestChanQueue_timeouts(t *testing.T) {
	q := NewChanQueue[int](1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := q.Take(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("take on empty: %v", err)
	}
	if !q.TryPut(1) || q.TryPut(2) {
		t.Fatal("TryPut should succeed once then fail")
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if err := q.Put(ctx2, 3); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("put on full: %v", err)
	}
}

type runner func([][]int, int, int, func(int) error) error

func runners() map[string]runner {
	return map[string]runner{"poisonPill": RunPoisonPill[int], "close": RunWithClose[int]}
}

func TestPipelines_everyItemHandledOnce(t *testing.T) {
	sources := [][]int{{1, 2, 3}, {4, 5}, {}, {6, 7, 8, 9, 10}}
	for name, run := range runners() {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var got []int
			done := testkit.Go(func() {
				err := run(sources, 3, 2, func(v int) error {
					mu.Lock()
					defer mu.Unlock()
					got = append(got, v)
					return nil
				})
				if err != nil {
					t.Error(err)
				}
			})
			testkit.AwaitDone(t, done, "pipeline should finish: missing pill or close?")
			slices.Sort(got)
			if !slices.Equal(got, []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}) {
				t.Fatalf("got %v", got)
			}
		})
	}
}

func TestPipelines_moreConsumersThanItems_allConsumersExit(t *testing.T) {
	for name, run := range runners() {
		t.Run(name, func(t *testing.T) {
			var n atomic.Int32
			done := testkit.Go(func() {
				_ = run([][]int{{1}}, 8, 1, func(int) error { n.Add(1); return nil })
			})
			testkit.AwaitDone(t, done, "idle consumers must still be stopped")
			if n.Load() != 1 {
				t.Fatalf("handled %d", n.Load())
			}
		})
	}
}

func TestPipelines_handlerErrors_areReturned(t *testing.T) {
	for name, run := range runners() {
		t.Run(name, func(t *testing.T) {
			err := run([][]int{{1, 2, 3}}, 2, 1, func(v int) error {
				if v == 2 {
					return fmt.Errorf("bad item %d", v)
				}
				return nil
			})
			if err == nil || err.Error() != "bad item 2" {
				t.Fatalf("err = %v", err)
			}
		})
	}
}
