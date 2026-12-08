package producerconsumer

import "context"

// PROBLEM   : The idiomatic Go bounded blocking queue, with timeouts.
// PATTERN   : A buffered channel already is State + Guard + Signal: the runtime keeps the ring
//
//	buffer, parks senders when it is full and receivers when it is empty, and wakes
//	exactly the right side. select + ctx adds timeouts and cancellation
//	(Java's offer(timeout) / poll(timeout)).
//
// PITFALL   : len(ch) is a snapshot that is stale the moment you read it. Never write
//
//	"if len(ch) < cap(ch) { ch <- v }": that is check-then-act. Use select with default.
type ChanQueue[T any] struct{ ch chan T }

func NewChanQueue[T any](capacity int) *ChanQueue[T] {
	if capacity < 1 {
		panic("capacity must be >= 1") // capacity 0 would be a rendezvous, not a queue
	}
	return &ChanQueue[T]{ch: make(chan T, capacity)}
}

// Put waits for space, or returns ctx.Err() (Java's offer with a timeout).
func (q *ChanQueue[T]) Put(ctx context.Context, item T) error {
	select {
	case q.ch <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Take waits for an item, or returns ctx.Err() (Java's poll with a timeout).
func (q *ChanQueue[T]) Take(ctx context.Context) (T, error) {
	select {
	case item := <-q.ch:
		return item, nil
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// TryPut never blocks.
func (q *ChanQueue[T]) TryPut(item T) bool {
	select {
	case q.ch <- item:
		return true
	default:
		return false
	}
}

func (q *ChanQueue[T]) Size() int { return len(q.ch) }
