package classic

import "sync"

// PROBLEM   : One bathroom. Men and women may not be inside at the same time, and at most
//             capacity people may be inside at once.
// PATTERN   : Monitor recipe with a COMPOUND guard. Do NOT hold the lock while using the resource.
// STATE     : inUseBy (None, Male or Female), occupants
// GUARD     : wait while (someone of the other gender is inside) or (occupants == capacity)
// SIGNAL    : Broadcast on exit (both genders may be waiting, for different reasons)
// PITFALL   : Holding the lock during use() serializes everyone. Blocking on a separate
//             semaphore while holding the lock stalls exits. One compound guard avoids both.
// FOLLOW-UP : Starvation. A steady stream of men starves the women. Fix: once someone of the
//             other gender is waiting, stop admitting your own gender (turn-taking, like writer
//             preference in primitives.ReadWriteLock).

type Gender int

const (
	None Gender = iota
	Male
	Female
)

type UnisexBathroom struct {
	capacity  int
	mu        sync.Mutex
	changed   *sync.Cond
	inUseBy   Gender // guarded by mu
	occupants int    // guarded by mu
}

func NewUnisexBathroom(capacity int) *UnisexBathroom {
	b := &UnisexBathroom{capacity: capacity}
	b.changed = sync.NewCond(&b.mu)
	return b
}

func (b *UnisexBathroom) UseBathroom(g Gender, use func()) {
	b.enter(g)
	defer b.exit() // runs even if use panics, so the bathroom is never left "occupied"
	use()          // runs WITHOUT the lock
}

func (b *UnisexBathroom) enter(g Gender) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for (b.inUseBy != None && b.inUseBy != g) || b.occupants == b.capacity {
		b.changed.Wait()
	}
	b.inUseBy = g
	b.occupants++
}

func (b *UnisexBathroom) exit() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.occupants--
	if b.occupants == 0 {
		b.inUseBy = None
	}
	b.changed.Broadcast()
}
