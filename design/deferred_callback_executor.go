package design

import (
	"container/heap"
	"errors"
	"sync"
	"time"
)

// PROBLEM   : Register callbacks to run after a delay. One executor goroutine runs them on time.
// PATTERN   : MIN-HEAP + TIMED WAIT that is INTERRUPTED BY NEW WORK.
//             The executor sleeps until the earliest deadline. Register pokes it through a
//             `wake` channel, so it wakes and recomputes how long to sleep (the new callback
//             may be earlier).
// STATE     : heap ordered by (runAt, seq), running flag
// GUARD     : heap empty -> wait for wake; head not due -> wait for timer OR wake
// SIGNAL    : Register and Shutdown do a NON-BLOCKING send on wake (buffer 1). If a poke is
//             already pending, a second one adds nothing, and a poke sent while the worker is
//             between "unlock" and "select" stays in the buffer, so it cannot be lost.
// PITFALL   : 1. Running the callback WHILE HOLDING THE LOCK blocks every Register call.
//             2. time.Sleep instead of select { timer, wake } means new callbacks cannot wake you.
//             3. A panicking callback would kill the program; recover it so one bad callback
//                does not stop the executor.
//             4. Before Go 1.23, a timer you did not Stop leaked until it fired.
// FOLLOW-UP : time.AfterFunc does all of this for you with the runtime's own timer heap
//             (one goroutine per fired callback). Java: ScheduledThreadPoolExecutor's
//             DelayedWorkQueue.

var ErrShutdown = errors.New("executor is shut down")

type scheduled struct {
	runAt time.Time
	seq   uint64 // tie-breaker: same deadline -> registration order
	task  func()
}

type taskHeap []scheduled

func (h taskHeap) Len() int { return len(h) }
func (h taskHeap) Less(i, j int) bool {
	if !h[i].runAt.Equal(h[j].runAt) {
		return h[i].runAt.Before(h[j].runAt)
	}
	return h[i].seq < h[j].seq
}
func (h taskHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *taskHeap) Push(x any)   { *h = append(*h, x.(scheduled)) }
func (h *taskHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

type DeferredCallbackExecutor struct {
	mu      sync.Mutex
	queue   taskHeap // guarded by mu
	seq     uint64
	running bool
	wake    chan struct{} // buffer 1
	stopped chan struct{}
}

func NewDeferredCallbackExecutor() *DeferredCallbackExecutor {
	e := &DeferredCallbackExecutor{running: true, wake: make(chan struct{}, 1), stopped: make(chan struct{})}
	go e.loop()
	return e
}

func (e *DeferredCallbackExecutor) poke() {
	select {
	case e.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
}

func (e *DeferredCallbackExecutor) Register(delay time.Duration, task func()) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.running {
		return ErrShutdown
	}
	heap.Push(&e.queue, scheduled{runAt: time.Now().Add(delay), seq: e.seq, task: task})
	e.seq++
	e.poke() // this callback may be the new earliest one
	return nil
}

// Shutdown stops the executor (pending callbacks are dropped) and waits for it to exit.
func (e *DeferredCallbackExecutor) Shutdown() {
	e.mu.Lock()
	e.running = false
	e.mu.Unlock()
	e.poke()
	<-e.stopped
}

func (e *DeferredCallbackExecutor) loop() {
	defer close(e.stopped)
	for {
		e.mu.Lock()
		if !e.running {
			e.mu.Unlock()
			return
		}
		if len(e.queue) == 0 {
			e.mu.Unlock()
			<-e.wake
			continue
		}
		wait := time.Until(e.queue[0].runAt) // time.Now is monotonic: wall-clock jumps are safe
		if wait <= 0 {
			due := heap.Pop(&e.queue).(scheduled)
			e.mu.Unlock()
			runSafely(due.task) // OUTSIDE the lock
			continue
		}
		e.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-e.wake:
			timer.Stop()
		}
	}
}

func runSafely(task func()) {
	defer func() { _ = recover() }() // one bad callback must not kill the executor
	task()
}
