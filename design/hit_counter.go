package design

import (
	"math"
	"sync"
	"time"
)

// PROBLEM   : LeetCode 362 (thread-safe). Count the hits in the last windowSeconds seconds.
// PATTERN   : RING BUFFER OF TIME BUCKETS. Each bucket stores (second, count). A bucket whose
//             stored second is old is stale, so reset it when that slot is reused.
// STATE     : bucketSecond[], bucketCount[]
// GUARD     : none (no waiting). Only atomicity of "check stale -> reset -> increment".
// PITFALL   : Making only the counts atomic (atomic.Int64 per bucket) does not make
//             reset + increment atomic: two goroutines can both reset, or an increment can land
//             in a stale bucket.
// FOLLOW-UP : For high contention, use lock STRIPING (one mutex per bucket). Memory is
//             O(window), not O(hits). Distributed: Redis INCR on per-second keys with a TTL.
//             The clock is injected so tests are deterministic.

// Clock returns the current time in whole seconds.
type Clock func() int64

func RealClock() int64 { return time.Now().Unix() }

type HitCounter struct {
	window       int64
	clock        Clock
	mu           sync.Mutex
	bucketSecond []int64
	bucketCount  []int64
}

func NewHitCounter(windowSeconds int, clock Clock) *HitCounter {
	h := &HitCounter{
		window:       int64(windowSeconds),
		clock:        clock,
		bucketSecond: make([]int64, windowSeconds),
		bucketCount:  make([]int64, windowSeconds),
	}
	for i := range h.bucketSecond {
		h.bucketSecond[i] = math.MinInt64 / 2 // "never": always outside the window
	}
	return h
}

func (h *HitCounter) Hit() {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.clock()
	i := ((now % h.window) + h.window) % h.window // floor mod: correct for negative times too
	if h.bucketSecond[i] != now {                 // stale slot from an older window: reuse it
		h.bucketSecond[i] = now
		h.bucketCount[i] = 0
	}
	h.bucketCount[i]++
}

func (h *HitCounter) Hits() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.clock()
	var total int64
	for i := range h.bucketSecond {
		if now-h.bucketSecond[i] < h.window {
			total += h.bucketCount[i]
		}
	}
	return total
}
