package design

import (
	"context"
	"time"
)

// PROBLEM   : (Asked at Netflix) A library offers only asynchronous execution with a callback.
//             Write a synchronous version that returns only after the callback has run.
// PATTERN   : ONE-SHOT SIGNAL. Wrap the callback: run the original, then close a done channel.
//             The caller receives from done.
// PITFALL   : The lost-wakeup bug of wait/notify (callback finishes BEFORE the caller starts
//             waiting) cannot happen here: a closed channel stays closed, so a late receiver
//             returns at once. Close in a DEFER so a panicking callback still releases the caller
//             (in Go the panic will crash the program anyway unless the callback recovers).
// FOLLOW-UP : Timeouts: select on done and ctx.Done(). If the caller gives up, the callback
//             still runs later; say whether that is acceptable. Propagate the callback's error
//             through a buffered result channel instead of a bare done channel.

// AsyncExecutor is the asynchronous API we were given.
type AsyncExecutor func(callback func())

// Delayed is a sample async executor: it does "work" on a new goroutine, then runs the callback.
func Delayed(work time.Duration) AsyncExecutor {
	return func(callback func()) {
		go func() {
			time.Sleep(work)
			callback()
		}()
	}
}

// ExecuteAndWait returns only after callback has finished.
func ExecuteAndWait(exec AsyncExecutor, callback func()) {
	_ = ExecuteAndWaitCtx(context.Background(), exec, callback)
}

// ExecuteAndWaitCtx is the same, but gives up when ctx is done.
func ExecuteAndWaitCtx(ctx context.Context, exec AsyncExecutor, callback func()) error {
	done := make(chan struct{})
	exec(func() {
		defer close(done)
		callback()
	})
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
