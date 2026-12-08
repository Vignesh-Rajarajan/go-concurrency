// Package primitives builds the standard tools yourself with S-G-S (State, Guard, Signal).
//
// Go's monitor is sync.Mutex + sync.Cond:
//
//	mu.Lock()
//	for !guard { cond.Wait() }   // Wait unlocks mu, sleeps, re-locks mu
//	mutate(state)
//	cond.Broadcast()             // or Signal() if every waiter waits for the same thing
//	mu.Unlock()
//
// sync.Cond's limit: Wait cannot time out or be cancelled. When you need that, replace the Cond
// with a channel that you CLOSE to broadcast and then replace (see CountDownLatch.Wait and
// internal/sema). The standard-library equivalents are listed in each file's FOLLOW-UP.
package primitives
