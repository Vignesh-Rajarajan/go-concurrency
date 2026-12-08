package basics

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// PROBLEM   : Run work concurrently and get results, errors and cancellation back.
// PATTERN   : Go has no Future or ExecutorService. The building blocks are:
//               future             -> a channel with buffer 1 that receives exactly one Result
//               ExecutorService    -> a fixed set of worker goroutines reading a task channel
//               CompletionService  -> one shared results channel: receive in completion order
//               CompletableFuture  -> goroutines + select (or golang.org/x/sync/errgroup)
// PITFALL   : 1. Errors are VALUES: return them on the result channel. A panic in a task
//                crashes the whole program unless the task itself recovers.
//             2. An UNBUFFERED result channel leaks the goroutine forever if the caller gives up
//                and never receives. Buffer 1 lets the goroutine finish and be collected.
//             3. Polling in a loop instead of blocking on a receive.
//             4. Sending on a closed channel panics: Shutdown() then Submit() is a bug.
// FOLLOW-UP : Pool size: CPU-bound ~ GOMAXPROCS; IO-bound work usually needs no pool in Go
//             (goroutines are cheap), only a LIMIT (a semaphore) to protect the downstream.
//             A bounded queue gives backpressure (Submit blocks) or rejection (TrySubmit).

// Result is the value a "future" delivers.
type Result[T any] struct {
	Value T
	Err   error
}

// Async runs fn on a new goroutine and returns a future for its result. A panic in fn is
// turned into an error instead of crashing the program.
func Async[T any](fn func() (T, error)) <-chan Result[T] {
	ch := make(chan Result[T], 1) // buffered: the goroutine never blocks on send, so never leaks
	go func() {
		var r Result[T]
		defer func() {
			if p := recover(); p != nil {
				r = Result[T]{Err: fmt.Errorf("task panicked: %v", p)}
			}
			ch <- r
		}()
		r.Value, r.Err = fn()
	}()
	return ch
}

// SumAsync computes 1 + 2 + ... + n on another goroutine.
func SumAsync(n int) <-chan Result[int64] {
	return Async(func() (int64, error) {
		var sum int64
		for i := 1; i <= n; i++ {
			sum += int64(i)
		}
		return sum, nil
	})
}

// FailingTask returns an error the normal Go way.
func FailingTask(msg string) <-chan Result[int] {
	return Async(func() (int, error) { return 0, fmt.Errorf("task failed: %s", msg) })
}

// PanickingTask panics; Async turns that into an error.
func PanickingTask(msg string) <-chan Result[int] {
	return Async(func() (int, error) { panic(msg) })
}

// CompletionOrder starts one task per delay and returns the task indexes in COMPLETION order
// (not start order). This is what Java's ExecutorCompletionService is for.
func CompletionOrder(delays []time.Duration) []int {
	finished := make(chan int, len(delays))
	for i, d := range delays {
		go func() {
			time.Sleep(d)
			finished <- i
		}()
	}
	order := make([]int, 0, len(delays))
	for range delays {
		order = append(order, <-finished) // blocks until the NEXT task finishes
	}
	return order
}

// Combine runs left and right concurrently and merges their results. If either fails, the
// other is cancelled through ctx and the first error is returned (fail fast, like errgroup).
func Combine[A, B, R any](ctx context.Context,
	left func(context.Context) (A, error),
	right func(context.Context) (B, error),
	merge func(A, B) R) (R, error) {

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	lc := Async(func() (A, error) { return left(ctx) })
	rc := Async(func() (B, error) { return right(ctx) })

	var a A
	var b B
	var zero R
	for range 2 {
		select {
		case r := <-lc:
			if r.Err != nil {
				return zero, r.Err // deferred cancel() stops the other side
			}
			a, lc = r.Value, nil // a nil channel is never ready: select ignores it from now on
		case r := <-rc:
			if r.Err != nil {
				return zero, r.Err
			}
			b, rc = r.Value, nil
		}
	}
	return merge(a, b), nil
}

// Pool is a fixed-size worker pool with a bounded task queue: Go's ExecutorService.
type Pool struct {
	tasks chan func()
	wg    sync.WaitGroup
}

func NewPool(workers, queueSize int) *Pool {
	p := &Pool{tasks: make(chan func(), queueSize)}
	p.wg.Add(workers)
	for range workers {
		go func() {
			defer p.wg.Done()
			for task := range p.tasks { // ends when tasks is closed AND drained
				task()
			}
		}()
	}
	return p
}

// Submit blocks while the queue is full: backpressure (Java's CallerRunsPolicy idea).
func (p *Pool) Submit(task func()) { p.tasks <- task }

// TrySubmit rejects the task instead of blocking (Java's AbortPolicy).
func (p *Pool) TrySubmit(task func()) bool {
	select {
	case p.tasks <- task:
		return true
	default:
		return false
	}
}

// Shutdown stops accepting work, lets queued tasks finish, and waits for the workers.
func (p *Pool) Shutdown() {
	close(p.tasks)
	p.wg.Wait()
}
