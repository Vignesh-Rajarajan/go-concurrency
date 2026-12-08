package producerconsumer

import "sync"

// PROBLEM   : LeetCode 1188. A fixed-capacity queue where Enqueue blocks when full and Dequeue
//
//	blocks when empty.
//
// PATTERN   : Monitor recipe, TWO guards on ONE sync.Cond, with a circular buffer.
// STATE     : items[], head, tail, size
// GUARD     : Enqueue waits while size == capacity; Dequeue waits while size == 0
// SIGNAL    : Broadcast after every change
// PITFALL   : Signal with producers AND consumers waiting on the same Cond. A producer can wake
//
//	another producer, the signal is lost, and everyone can end up waiting.
//	Use Broadcast, or two Conds (TwoCondQueue).
//
// FOLLOW-UP : In real Go code, `make(chan T, capacity)` IS a bounded blocking queue. See
//
//	ChanQueue. Build this one to show you understand what the channel does for you.
type BoundedQueue[T any] struct {
	mu               sync.Mutex
	cond             *sync.Cond
	items            []T
	head, tail, size int
}

func NewBoundedQueue[T any](capacity int) *BoundedQueue[T] {
	if capacity < 1 {
		panic("capacity must be >= 1")
	}
	q := &BoundedQueue[T]{items: make([]T, capacity)}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *BoundedQueue[T]) Enqueue(item T) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.size == len(q.items) {
		q.cond.Wait()
	}
	q.items[q.tail] = item
	q.tail = (q.tail + 1) % len(q.items)
	q.size++
	q.cond.Broadcast()
}

func (q *BoundedQueue[T]) Dequeue() T {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.size == 0 {
		q.cond.Wait()
	}
	item := q.items[q.head]
	var zero T
	q.items[q.head] = zero // drop the reference so the GC can reclaim it
	q.head = (q.head + 1) % len(q.items)
	q.size--
	q.cond.Broadcast()
	return item
}

func (q *BoundedQueue[T]) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size
}
