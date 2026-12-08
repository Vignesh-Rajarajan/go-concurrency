package primitives

import "sync"

// PROBLEM   : Build a mutex from a monitor (sync.Cond).
// PATTERN   : Monitor recipe. STATE = locked; GUARD = locked; SIGNAL = Signal on unlock.
// PITFALL   : The same goroutine calling Lock twice DEADLOCKS ITSELF (non-reentrant).
//
//	Go has no goroutine identity, so unlike the Java version this lock cannot check
//	that the unlocker is the owner. sync.Mutex has the same rule: any goroutine may
//	unlock it, and unlocking an unlocked mutex is a fatal error.
//
// FOLLOW-UP : Signal is fine here because every waiter waits for the same thing ("lock free").
//
//	It is not fair (barging). sync.Mutex switches to FIFO "starvation mode" after a
//	waiter has been stuck for more than 1 ms.
type NonReentrantLock struct {
	mu     sync.Mutex
	cond   *sync.Cond
	locked bool // guarded by mu
}

func NewNonReentrantLock() *NonReentrantLock {
	l := &NonReentrantLock{}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *NonReentrantLock) Lock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.locked {
		l.cond.Wait()
	}
	l.locked = true
}

func (l *NonReentrantLock) TryLock() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.locked {
		return false
	}
	l.locked = true
	return true
}

func (l *NonReentrantLock) Unlock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.locked {
		panic("unlock of unlocked NonReentrantLock")
	}
	l.locked = false
	l.cond.Signal()
}

func (l *NonReentrantLock) IsLocked() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.locked
}
