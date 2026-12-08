package producerconsumer

import (
	"errors"
	"sync"
)

// PROBLEM   : P producers and C consumers share a bounded queue. How do consumers know when to stop?
// PATTERN   : (a) POISON PILL, ported from Java: after ALL producers finish, put C sentinels in
//                 the queue; each consumer exits when it takes one.
//             (b) CLOSE THE CHANNEL, the Go idiom: after all producers finish, close(ch). Every
//                 consumer's `for v := range ch` loop ends after the queue is drained. One close
//                 reaches every consumer, so there is no pill count to get wrong.
// PITFALL   : 1. Stopping consumers before EVERY producer is done (a consumer quits too early).
//             2. (a) Fewer pills than consumers: some consumers hang forever.
//             3. (b) Closing from a producer, or closing twice: sending on / closing a closed
//                channel PANICS. Rule: only the single owner closes, after the senders are done.
// FOLLOW-UP : Backpressure comes free from the bounded capacity. For errors and cancellation,
//             golang.org/x/sync/errgroup plus a context is the usual production shape.

type message[T any] struct {
	value  T
	poison bool
}

// RunPoisonPill feeds each source from its own producer goroutine and calls handler
// (concurrently) once per item. It returns after every item has been handled, with the
// errors returned by handler joined together.
func RunPoisonPill[T any](sources [][]T, consumers, capacity int, handler func(T) error) error {
	queue := make(chan message[T], capacity)
	var producers, workers sync.WaitGroup
	errs := make(chan error, consumers)

	for _, src := range sources {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for _, v := range src {
				queue <- message[T]{value: v}
			}
		}()
	}
	for range consumers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var errList []error
			for {
				m := <-queue
				if m.poison {
					errs <- errors.Join(errList...)
					return
				}
				if err := handler(m.value); err != nil {
					errList = append(errList, err)
				}
			}
		}()
	}

	producers.Wait() // 1. wait for ALL producers
	for range consumers {
		queue <- message[T]{poison: true} // 2. then send one pill per consumer
	}
	workers.Wait()
	close(errs)
	var all []error
	for err := range errs {
		all = append(all, err)
	}
	return errors.Join(all...)
}

// RunWithClose is the same pipeline written the Go way.
func RunWithClose[T any](sources [][]T, consumers, capacity int, handler func(T) error) error {
	queue := make(chan T, capacity)
	var producers, workers sync.WaitGroup
	var mu sync.Mutex
	var all []error

	for _, src := range sources {
		producers.Add(1)
		go func() {
			defer producers.Done()
			for _, v := range src {
				queue <- v
			}
		}()
	}
	go func() {
		producers.Wait()
		close(queue) // the owner closes, once, after every sender is done
	}()
	for range consumers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for v := range queue { // ends when queue is closed AND empty
				if err := handler(v); err != nil {
					mu.Lock()
					all = append(all, err)
					mu.Unlock()
				}
			}
		}()
	}
	workers.Wait()
	return errors.Join(all...)
}
