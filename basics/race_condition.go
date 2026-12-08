package basics

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
)

// PROBLEM   : N goroutines each increment a shared counter K times. We expect N*K at the end.
// PATTERN   : Mutual exclusion. Make the read-modify-write step atomic.
// STATE     : one int64 count
// GUARD     : none. Nobody waits for a condition; we only need atomicity.
// SIGNAL    : none
// PITFALL   : count++ is three steps (read, add, write), so two goroutines can lose an update.
//             Go has no `volatile`. Every shared variable needs a mutex, a channel or sync/atomic,
//             otherwise it is a DATA RACE, which the Go memory model calls undefined behaviour.
//             `go test -race` finds it.
// FOLLOW-UP : sync.Mutex (simple) vs atomic.Int64 (CAS, lock-free) vs a sharded counter
//             (Java's LongAdder: striped cells, best for write-heavy metrics).
//
// JAVA -> GO: synchronized -> sync.Mutex; AtomicLong -> atomic.Int64; LongAdder -> ShardedCounter.

type Counter interface {
	Increment()
	Get() int64
}

// UnsafeCounter is BROKEN on purpose: it shows lost updates (and fails `go test -race`).
type UnsafeCounter struct{ count int64 }

func (c *UnsafeCounter) Increment() { c.count++ }
func (c *UnsafeCounter) Get() int64 { return c.count }

// MutexCounter is fix 1: a lock around the read-modify-write.
type MutexCounter struct {
	mu    sync.Mutex // guards count. Convention: put the mutex right above the fields it guards.
	count int64
}

func (c *MutexCounter) Increment() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
}

func (c *MutexCounter) Get() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count
}

// AtomicCounter is fix 2: a hardware compare-and-swap / atomic add.
type AtomicCounter struct{ count atomic.Int64 }

func (c *AtomicCounter) Increment() { c.count.Add(1) }
func (c *AtomicCounter) Get() int64 { return c.count.Load() }

// paddedCell keeps each cell on its own 64-byte cache line to avoid FALSE SHARING.
type paddedCell struct {
	n atomic.Int64
	_ [56]byte
}

// ShardedCounter is fix 3: like Java's LongAdder. Writers spread over cells, so they rarely
// touch the same cache line. Get() is a sum, NOT an atomic snapshot.
type ShardedCounter struct{ cells []paddedCell }

func NewShardedCounter(shards int) *ShardedCounter {
	return &ShardedCounter{cells: make([]paddedCell, shards)}
}

// Increment picks a random cell. math/rand/v2's top-level functions use a per-thread
// runtime source, so choosing a cell does not itself become a point of contention.
func (c *ShardedCounter) Increment() { c.cells[rand.IntN(len(c.cells))].n.Add(1) }

func (c *ShardedCounter) Get() int64 {
	var total int64
	for i := range c.cells {
		total += c.cells[i].n.Load()
	}
	return total
}

// IncrementConcurrently runs `goroutines` goroutines that each call Increment() perG times,
// then returns Get(). wg.Wait() gives a happens-before edge, so we see every worker's writes.
func IncrementConcurrently(c Counter, goroutines, perG int) int64 {
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1) // Add BEFORE `go`, never inside the goroutine
		go func() {
			defer wg.Done()
			for range perG {
				c.Increment()
			}
		}()
	}
	wg.Wait()
	return c.Get()
}
