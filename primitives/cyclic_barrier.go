package primitives

import "sync"

// PROBLEM   : N goroutines each call Await(). Nobody passes until all N have arrived. Then it
//
//	resets for the next round.
//
// PATTERN   : Monitor recipe with a GENERATION number.
// STATE     : arrived, generation
// GUARD     : wait while my generation is still the current one
// SIGNAL    : the last arriver runs the action, resets arrived, bumps generation, Broadcasts
// PITFALL   : Waiting on "arrived < parties" breaks on reuse. A fast goroutine can re-enter the
//
//	next round and change "arrived" before slow ones wake up. The generation number
//	makes each round's wake-up condition stable.
//
// FOLLOW-UP : Java's CyclicBarrier adds a "broken" state for interrupts/timeouts. Go has no
//
//	barrier in the standard library; for one-shot fan-in, sync.WaitGroup is enough.
type CyclicBarrier struct {
	mu         sync.Mutex
	cond       *sync.Cond
	parties    int
	action     func() // optional; run by the last arriver before anyone is released
	arrived    int
	generation uint64
}

// NewCyclicBarrier creates a barrier for parties goroutines. action may be nil.
func NewCyclicBarrier(parties int, action func()) *CyclicBarrier {
	if parties < 1 {
		panic("parties must be >= 1")
	}
	b := &CyclicBarrier{parties: parties, action: action}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// Await returns this goroutine's arrival index: parties-1 for the first arriver and 0 for the
// last (same as Java).
func (b *CyclicBarrier) Await() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	myGeneration := b.generation
	index := b.parties - 1 - b.arrived
	b.arrived++
	if b.arrived == b.parties {
		if b.action != nil {
			b.action() // runs while the others are still waiting (Java semantics)
		}
		b.arrived = 0
		b.generation++
		b.cond.Broadcast()
		return index
	}
	for myGeneration == b.generation {
		b.cond.Wait()
	}
	return index
}
