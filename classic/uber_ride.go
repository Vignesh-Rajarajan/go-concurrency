package classic

import (
	"context"
	"slices"
	"sync"

	"concurrency/internal/sema"
	"concurrency/primitives"
)

// PROBLEM   : Uber seating. Democrats and Republicans request rides. A car seats 4 and may only
//             leave as 4D, 4R or 2D+2R (never 3+1).
// PATTERN   : LEADER ELECTION + per-party waiting rooms + barrier.
//             The arrival that COMPLETES a valid group becomes the leader. It releases exactly
//             the waiters it needs from each waiting room (semaphore) and holds the lock until
//             the car leaves, so the next group cannot form in the middle of this one.
// STATE     : waiting counts per party (guarded by mu), one semaphore(0) per party, barrier(4)
// PITFALL   : 1. Releasing the lock before the barrier trips. A second group then forms at the
//                same time and goroutines from both groups meet at the barrier.
//             2. Waiting for the semaphore while holding the lock (deadlock).
// FOLLOW-UP : Generalize to K groups and any allowed mixes (check allowed compositions in a table).
//
// JAVA -> GO: sync.Mutex is not owned by a goroutine, but here the leader locks and unlocks it on
// the same goroutine anyway, exactly like the Java ReentrantLock version.

type Party int

const (
	Democrat Party = iota
	Republican
)

type UberRide struct {
	mu                    sync.Mutex
	democrats, republican int // waiting counts, guarded by mu
	waiting               [2]*sema.Semaphore

	carMu      sync.Mutex
	currentCar []Party // riders seated in the forming car, guarded by carMu
	carFull    *primitives.CyclicBarrier
}

// NewUberRide calls onDepart with the 4 riders of each car (from the barrier action).
func NewUberRide(onDepart func([]Party)) *UberRide {
	u := &UberRide{waiting: [2]*sema.Semaphore{sema.New(0), sema.New(0)}}
	u.carFull = primitives.NewCyclicBarrier(4, func() {
		u.carMu.Lock()
		riders := slices.Clone(u.currentCar)
		u.currentCar = u.currentCar[:0]
		u.carMu.Unlock()
		onDepart(riders)
	})
	return u
}

func (u *UberRide) SeatDemocrat()   { u.seat(Democrat) }
func (u *UberRide) SeatRepublican() { u.seat(Republican) }

func (u *UberRide) count(p Party) *int {
	if p == Democrat {
		return &u.democrats
	}
	return &u.republican
}

func (u *UberRide) seat(p Party) {
	other := 1 - p
	mine, theirs := u.count(p), u.count(other)
	leader := false

	u.mu.Lock()
	*mine++
	switch {
	case *mine == 4: // 4 of my party
		u.waiting[p].Release(3)
		*mine -= 4
		leader = true
	case *mine == 2 && *theirs >= 2: // 2 + 2
		u.waiting[p].Release(1)
		u.waiting[other].Release(2)
		*mine -= 2
		*theirs -= 2
		leader = true
	default:
		u.mu.Unlock() // NEVER block on the semaphore while holding the lock
		_ = u.waiting[p].Acquire(context.Background(), 1)
	}

	u.carMu.Lock()
	u.currentCar = append(u.currentCar, p)
	u.carMu.Unlock()

	u.carFull.Await()
	if leader {
		u.mu.Unlock() // the next group may form only after this car has left
	}
}
