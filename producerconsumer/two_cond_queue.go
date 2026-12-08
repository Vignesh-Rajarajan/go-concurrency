package producerconsumer

import "sync"

// PROBLEM   : Same as BoundedQueue, built with one Mutex and TWO Conds (Java's
//
//	BoundedBlockingQueueWithConditions).
//
// PATTERN   : Lock recipe: lock; for !guard { cond.Wait() }; act; otherCond.Signal(); unlock.
// STATE     : items (slice used as a FIFO), capacity
// GUARD     : notFull / notEmpty, a SEPARATE wait set for each kind of waiter
// SIGNAL    : Signal (not Broadcast) is safe here: everyone waiting on one Cond waits for the
//
//	same thing, so waking one is enough.
//
// PITFALL   : Both Conds MUST share the same Mutex, or the guard check and the wait are not atomic.
// FOLLOW-UP : Java's ArrayBlockingQueue uses this design. The timed offer/poll of the Java version
//
//	cannot be built on sync.Cond (it has no timed wait): see ChanQueue.Put/Take with
//	a context for the Go way.
type TwoCondQueue[T any] struct {
	mu       sync.Mutex
	notFull  *sync.Cond
	notEmpty *sync.Cond
	items    []T
	capacity int
}

func NewTwoCondQueue[T any](capacity int) *TwoCondQueue[T] {
	if capacity < 1 {
		panic("capacity must be >= 1")
	}
	q := &TwoCondQueue[T]{capacity: capacity}
	q.notFull = sync.NewCond(&q.mu)
	q.notEmpty = sync.NewCond(&q.mu)
	return q
}

func (q *TwoCondQueue[T]) Put(item T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == q.capacity {
		q.notFull.Wait()
	}
	q.items = append(q.items, item)
	q.notEmpty.Signal()
}

func (q *TwoCondQueue[T]) Take() T {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.items) == 0 {
		q.notEmpty.Wait()
	}
	item := q.items[0]
	var zero T
	q.items[0] = zero
	q.items = q.items[1:]
	q.notFull.Signal()
	return item
}

func (q *TwoCondQueue[T]) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
