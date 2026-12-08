package design

import (
	"context"
	"math"
	"sync"
	"time"
)

// PROBLEM   : Allow at most refillPerSecond requests per second on average, with bursts of up
//             to capacity.
// PATTERN   : LAZY REFILL. There is no background goroutine adding tokens. On every call, add
//             elapsed * rate tokens (capped at capacity), then try to take one.
// STATE     : tokens (float64), lastRefill
// GUARD     : tokens >= 1
// SIGNAL    : none needed. A waiter computes how long until the next token and sleeps that long
//             WITHOUT holding the lock, then re-checks.
// PITFALL   : A background refill goroutine per bucket does not scale to millions of users.
//             Use a monotonic clock (Go's time.Now carries one; time.Since uses it).
//             Never sleep while holding the mutex.
// FOLLOW-UP : golang.org/x/time/rate.Limiter is the production version (Allow/Wait/Reserve).
//             Distributed limiter: the bucket in Redis, updated by an atomic Lua script.
//             Alternatives: leaky bucket, fixed window, sliding-window log or counter.

// NanoClock returns monotonic time in nanoseconds. Injected so tests are deterministic.
type NanoClock func() int64

var processStart = time.Now()

func RealNanoClock() int64 { return int64(time.Since(processStart)) }

type TokenBucket struct {
	capacity      float64
	tokensPerNano float64
	clock         NanoClock
	mu            sync.Mutex
	tokens        float64 // guarded by mu
	lastRefill    int64   // guarded by mu
}

func NewTokenBucket(capacity int, refillPerSecond float64, clock NanoClock) *TokenBucket {
	if capacity < 1 || refillPerSecond <= 0 {
		panic("capacity >= 1 and refillPerSecond > 0 required")
	}
	return &TokenBucket{
		capacity:      float64(capacity),
		tokensPerNano: refillPerSecond / 1e9,
		clock:         clock,
		tokens:        float64(capacity), // start full: allow an initial burst
		lastRefill:    clock(),
	}
}

// TryAcquire takes a token if one is available. It never blocks.
func (b *TokenBucket) TryAcquire() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Acquire waits until a token is available or ctx is done. Use with a real clock.
func (b *TokenBucket) Acquire(ctx context.Context) error {
	for {
		b.mu.Lock()
		b.refill()
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration(math.Ceil((1 - b.tokens) / b.tokensPerNano))
		b.mu.Unlock() // sleep WITHOUT the lock

		timer := time.NewTimer(max(wait, time.Millisecond))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func (b *TokenBucket) Available() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	return b.tokens
}

func (b *TokenBucket) refill() {
	now := b.clock()
	b.tokens = min(b.capacity, b.tokens+float64(now-b.lastRefill)*b.tokensPerNano)
	b.lastRefill = now
}
