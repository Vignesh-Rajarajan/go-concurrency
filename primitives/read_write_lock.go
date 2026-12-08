package primitives

import "sync"

// PROBLEM   : Many readers may hold the lock at the same time; a writer needs it alone.
// PATTERN   : Monitor recipe with TWO guards, and WRITER PREFERENCE.
// STATE     : activeReaders, writerActive, waitingWriters
// GUARD     : reader waits while a writer is active OR a writer is waiting (stops writer starvation)
//
//	writer waits while a writer is active OR any reader is active
//
// SIGNAL    : Broadcast on every release (readers and writers wait for different things)
// PITFALL   : The reader-preferring version (readers ignore waiting writers) starves writers.
//
//	Signal can wake a reader when only a writer could proceed, so the signal is lost.
//
// FOLLOW-UP : sync.RWMutex is writer-preferring in the same way: once a writer calls Lock, new
//
//	RLock calls block. That also means RECURSIVE RLock can deadlock (goroutine holds
//	RLock, a writer queues, the same goroutine calls RLock again and waits behind it).
//	RWMutex only pays off when reads are long or far more common than writes.
type ReadWriteLock struct {
	mu             sync.Mutex
	cond           *sync.Cond
	activeReaders  int
	writerActive   bool
	waitingWriters int
}

func NewReadWriteLock() *ReadWriteLock {
	l := &ReadWriteLock{}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *ReadWriteLock) RLock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.writerActive || l.waitingWriters > 0 {
		l.cond.Wait()
	}
	l.activeReaders++
}

func (l *ReadWriteLock) RUnlock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.activeReaders == 0 {
		panic("RUnlock with no active reader")
	}
	l.activeReaders--
	l.cond.Broadcast()
}

func (l *ReadWriteLock) Lock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.waitingWriters++
	for l.writerActive || l.activeReaders > 0 {
		l.cond.Wait()
	}
	l.waitingWriters--
	l.writerActive = true
}

func (l *ReadWriteLock) Unlock() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.writerActive {
		panic("Unlock with no active writer")
	}
	l.writerActive = false
	l.cond.Broadcast()
}

func (l *ReadWriteLock) ActiveReaders() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.activeReaders
}

func (l *ReadWriteLock) IsWriteLocked() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.writerActive
}
