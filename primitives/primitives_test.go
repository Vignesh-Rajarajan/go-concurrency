package primitives

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"concurrency/internal/testkit"
)

// --- NonReentrantLock ---

func TestNonReentrantLock_mutualExclusion(t *testing.T) {
	l := NewNonReentrantLock()
	count := 0
	var tasks []func()
	for range 20 {
		tasks = append(tasks, func() {
			for range 500 {
				l.Lock()
				count++ // a data race unless the lock works; -race would catch it
				l.Unlock()
			}
		})
	}
	testkit.RunConcurrently(t, tasks...)
	if count != 20*500 {
		t.Fatalf("count = %d", count)
	}
}

func TestNonReentrantLock_secondLock_blocksUntilUnlock(t *testing.T) {
	l := NewNonReentrantLock()
	l.Lock()
	done := testkit.Go(l.Lock)
	testkit.AssertBlocked(t, done, "second Lock must wait")
	if l.TryLock() {
		t.Fatal("TryLock must fail while locked")
	}
	l.Unlock()
	testkit.AwaitDone(t, done, "waiter should get the lock")
	if !l.IsLocked() {
		t.Fatal("waiter should now hold the lock")
	}
}

func TestNonReentrantLock_unlockWhenUnlocked_panics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	NewNonReentrantLock().Unlock()
}

// --- ReentrantLock ---

func TestReentrantLock_ownerCanRelock(t *testing.T) {
	l, me := NewReentrantLock(), NewOwner()
	done := testkit.Go(func() {
		l.Lock(me)
		l.Lock(me) // would self-deadlock with a non-reentrant lock
	})
	testkit.AwaitDone(t, done, "owner must be able to lock twice")
	if l.HoldCount(me) != 2 {
		t.Fatalf("hold count %d", l.HoldCount(me))
	}
}

func TestReentrantLock_otherOwnerWaitsUntilFullyReleased(t *testing.T) {
	l, a, b := NewReentrantLock(), NewOwner(), NewOwner()
	l.Lock(a)
	l.Lock(a)
	done := testkit.Go(func() { l.Lock(b) })
	l.Unlock(a)
	testkit.AssertBlocked(t, done, "b must wait: a still holds once")
	l.Unlock(a)
	testkit.AwaitDone(t, done, "b should get the lock")
	if l.HoldCount(b) != 1 || l.HoldCount(a) != 0 {
		t.Fatal("ownership did not move to b")
	}
}

func TestReentrantLock_unlockByNonOwner_panics(t *testing.T) {
	l := NewReentrantLock()
	l.Lock(NewOwner())
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	l.Unlock(NewOwner())
}

// --- Semaphores ---

func assertConcurrencyLimit(t *testing.T, permits int, acquire, release func()) {
	t.Helper()
	var inside, maxInside atomic.Int32
	var tasks []func()
	for range 30 {
		tasks = append(tasks, func() {
			acquire()
			n := inside.Add(1)
			for {
				m := maxInside.Load()
				if n <= m || maxInside.CompareAndSwap(m, n) {
					break
				}
			}
			time.Sleep(time.Millisecond)
			inside.Add(-1)
			release()
		})
	}
	testkit.RunConcurrently(t, tasks...)
	if m := maxInside.Load(); m > int32(permits) || m < 1 {
		t.Fatalf("max inside = %d, limit %d", m, permits)
	}
}

func TestCountingSemaphore_neverExceedsPermits(t *testing.T) {
	s := NewCountingSemaphore(3)
	assertConcurrencyLimit(t, 3, s.Acquire, s.Release)
	if s.Available() != 3 {
		t.Fatalf("available %d", s.Available())
	}
}

func TestCountingSemaphore_exhausted_blocksAndTryFails(t *testing.T) {
	s := NewCountingSemaphore(1)
	s.Acquire()
	if s.TryAcquire() {
		t.Fatal("no permits left")
	}
	done := testkit.Go(s.Acquire)
	testkit.AssertBlocked(t, done, "acquire must wait")
	s.Release()
	testkit.AwaitDone(t, done, "acquire should proceed after release")
}

func TestCountingSemaphore_releaseBeyondMax_panics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	NewCountingSemaphore(2).Release()
}

func TestChanSemaphore_neverExceedsPermits(t *testing.T) {
	s := NewChanSemaphore(3)
	assertConcurrencyLimit(t, 3, func() { _ = s.Acquire(context.Background()) }, s.Release)
	if s.Available() != 3 {
		t.Fatalf("available %d", s.Available())
	}
}

func TestChanSemaphore_exhausted_acquireHonoursTimeout(t *testing.T) {
	s := NewChanSemaphore(1)
	if !s.TryAcquire() || s.TryAcquire() {
		t.Fatal("exactly one permit expected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

// --- ReadWriteLock ---

func TestReadWriteLock_readersShare(t *testing.T) {
	l := NewReadWriteLock()
	l.RLock()
	done := testkit.Go(l.RLock)
	testkit.AwaitDone(t, done, "second reader must not wait")
	if l.ActiveReaders() != 2 {
		t.Fatalf("active readers %d", l.ActiveReaders())
	}
}

func TestReadWriteLock_writerWaitsForReaders(t *testing.T) {
	l := NewReadWriteLock()
	l.RLock()
	done := testkit.Go(l.Lock)
	testkit.AssertBlocked(t, done, "writer must wait for the reader")
	l.RUnlock()
	testkit.AwaitDone(t, done, "writer should proceed")
	if !l.IsWriteLocked() {
		t.Fatal("writer should hold the lock")
	}
}

func TestReadWriteLock_waitingWriterBlocksNewReaders(t *testing.T) {
	l := NewReadWriteLock()
	l.RLock()
	writer := testkit.Go(l.Lock)
	testkit.AssertBlocked(t, writer, "writer waits for the reader")
	reader := testkit.Go(l.RLock)
	testkit.AssertBlocked(t, reader, "writer preference: a new reader waits behind the writer")
	l.RUnlock()
	testkit.AwaitDone(t, writer, "writer goes first")
	testkit.AssertBlocked(t, reader, "reader still waits while the writer holds the lock")
	l.Unlock()
	testkit.AwaitDone(t, reader, "reader goes after the writer")
}

func TestReadWriteLock_writersExclusive(t *testing.T) {
	l := NewReadWriteLock()
	value := 0
	var tasks []func()
	for i := range 20 {
		if i%4 == 0 {
			tasks = append(tasks, func() { l.Lock(); value++; l.Unlock() })
		} else {
			tasks = append(tasks, func() { l.RLock(); _ = value; l.RUnlock() })
		}
	}
	testkit.RunConcurrently(t, tasks...)
	if value != 5 {
		t.Fatalf("value %d", value)
	}
}

// --- CountDownLatch ---

func TestCountDownLatch_waitReleasedAtZero(t *testing.T) {
	l := NewCountDownLatch(3)
	done := testkit.Go(func() { _ = l.Wait(context.Background()) })
	l.CountDown()
	l.CountDown()
	testkit.AssertBlocked(t, done, "count is still 1")
	l.CountDown()
	testkit.AwaitDone(t, done, "count reached 0")
	l.CountDown() // extra countdowns are ignored and must not double-close
	if l.Count() != 0 {
		t.Fatal("count must stay 0")
	}
}

func TestCountDownLatch_zero_neverBlocks(t *testing.T) {
	if err := NewCountDownLatch(0).Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestCountDownLatch_waitTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := NewCountDownLatch(1).Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

// --- CyclicBarrier ---

func TestCyclicBarrier_nobodyPassesUntilAllArrive(t *testing.T) {
	b := NewCyclicBarrier(3, nil)
	first := testkit.Go(func() { b.Await() })
	second := testkit.Go(func() { b.Await() })
	testkit.AssertBlocked(t, first, "only 2 of 3 arrived")
	b.Await()
	testkit.AwaitDone(t, first, "released")
	testkit.AwaitDone(t, second, "released")
}

func TestCyclicBarrier_reusedManyRounds_noGoroutineRunsAhead(t *testing.T) {
	const parties, rounds = 4, 50
	var mu sync.Mutex
	var log []int // the round number each goroutine is in when it arrives
	b := NewCyclicBarrier(parties, nil)
	var tasks []func()
	for range parties {
		tasks = append(tasks, func() {
			for r := range rounds {
				mu.Lock()
				log = append(log, r)
				mu.Unlock()
				b.Await()
			}
		})
	}
	testkit.RunConcurrently(t, tasks...)
	// Every round's 4 arrivals must be logged before any arrival of the next round.
	sorted := slices.Clone(log)
	slices.Sort(sorted)
	if !slices.Equal(log, sorted) {
		t.Fatal("a goroutine entered the next round before the barrier tripped")
	}
}

func TestCyclicBarrier_actionRunsOncePerRoundAndIndexesAreDistinct(t *testing.T) {
	var actions atomic.Int32
	b := NewCyclicBarrier(3, func() { actions.Add(1) })
	var got testkit.Recorder[int]
	testkit.RunConcurrently(t,
		func() { got.Add(b.Await()) }, func() { got.Add(b.Await()) }, func() { got.Add(b.Await()) })
	idx := got.Items()
	slices.Sort(idx)
	if !slices.Equal(idx, []int{0, 1, 2}) || actions.Load() != 1 {
		t.Fatalf("indexes %v, actions %d", idx, actions.Load())
	}
}
