// Package ordering: make goroutines take turns in a fixed order.
//
// Two patterns, used throughout:
//
//  1. SEMAPHORE BATON (channels): "receive from MY gate, do work, send to the NEXT gate".
//     In Go a gate is `make(chan struct{}, 1)`: a send puts a permit in, a receive takes it out.
//     A gate that "starts open" gets one permit up front.
//  2. SHARED COUNTER + PREDICATE (sync.Cond): lock; for !myTurn { cond.Wait() }; act;
//     change state; cond.Broadcast(). This generalizes to K goroutines with K predicates.
//
// JAVA -> GO: Semaphore(0/1) -> buffered channel of capacity 1; synchronized + wait/notifyAll ->
// sync.Mutex + sync.Cond (Wait/Broadcast). As in Java, Wait must be called in a LOOP.
package ordering

// gate is a binary semaphore made from a channel.
type gate chan struct{}

func newGate(open bool) gate {
	g := make(gate, 1)
	if open {
		g <- struct{}{}
	}
	return g
}

func (g gate) acquire() { <-g }
func (g gate) release() { g <- struct{}{} }
