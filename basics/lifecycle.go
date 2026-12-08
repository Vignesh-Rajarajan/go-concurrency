package basics

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// PROBLEM   : Know the goroutine API cold: `go f()` vs `f()`, joining, cancellation, and leaks.
// PATTERN   : Lifecycle. A goroutine has no handle, no name, no state you can query, and cannot
//             be killed from outside. You get those by convention instead:
//               join      -> a done channel or sync.WaitGroup
//               interrupt -> context.Context (cooperative: the goroutine must check ctx.Done())
//               daemon    -> EVERY goroutine is a "daemon": when main returns, the program exits
//                            without waiting for them, and their defers do not run.
// PITFALL   : 1. Calling f() instead of `go f()` runs it on YOUR goroutine (Java: run() vs start()).
//             2. Swallowing ctx.Err(). Return it (wrapped) so the caller knows the work was
//                cancelled. This is Go's "restore the interrupt flag".
//             3. GOROUTINE LEAKS: a goroutine blocked forever on a channel nobody will ever use
//                is never collected. Every goroutine you start needs a way to stop.
//             4. A panic in ANY goroutine crashes the WHOLE program (in Java it only kills that
//                thread). recover() only works in the goroutine that panicked.
// FOLLOW-UP : Goroutines are cheap (~2 KB of stack that grows) and the runtime multiplexes them
//             onto GOMAXPROCS OS threads (the M:N "GMP" scheduler). Blocking IO parks the
//             goroutine, not the thread: Java 21 virtual threads copied this model.

// goroutineID parses "goroutine 18 [running]:" from a stack trace. DEBUG/TEACHING ONLY: Go
// hides goroutine IDs on purpose so nobody builds goroutine-local storage on top of them.
func goroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	fields := strings.Fields(string(buf[:n]))
	id, _ := strconv.ParseUint(fields[1], 10, 64)
	return id
}

// RanOnNewGoroutine reports whether the body ran on a different goroutine from the caller.
func RanOnNewGoroutine(useGo bool) bool {
	caller := goroutineID()
	var ranOn uint64
	body := func() { ranOn = goroutineID() }
	if useGo {
		done := make(chan struct{})
		go func() {
			defer close(done)
			body()
		}()
		<-done // join; closing done also publishes ranOn to us (happens-before)
	} else {
		body() // just a function call
	}
	return ranOn != caller
}

// SleepUntilCancelled blocks "forever" until ctx is cancelled. Cooperative cancellation.
// started is closed once the goroutine is running, so a test can cancel at the right time.
func SleepUntilCancelled(ctx context.Context, started chan<- struct{}) error {
	close(started)
	<-ctx.Done()
	return fmt.Errorf("sleeper stopped: %w", ctx.Err()) // propagate, never swallow
}

// Start runs fn on a new goroutine and returns join, which blocks until fn returns.
func Start(fn func()) (join func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return func() { <-done }
}

// StartTicker calls tick every interval until ctx is cancelled. It returns a channel that is
// closed once the goroutine has fully exited. This is the leak-free shape of a background loop:
// a select on ctx.Done(), and a defer that releases the resources (here, the ticker).
func StartTicker(ctx context.Context, interval time.Duration, tick func()) <-chan struct{} {
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				tick()
			}
		}
	}()
	return stopped
}
