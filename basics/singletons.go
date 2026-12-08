package basics

import (
	"sync"
	"sync/atomic"
)

// PROBLEM   : Create exactly one instance, lazily, when many goroutines ask for it.
// PATTERN   : Safe publication.
// PITFALL   : Plain lazy init (if v == nil { v = New() }) can create two instances, and it is a
//             data race. Double-checked locking with a PLAIN pointer is also a data race in Go;
//             the fast-path read must be atomic (atomic.Pointer), the Go version of `volatile`.
// FOLLOW-UP : sync.Once / sync.OnceValue is the Go answer, like Java's holder idiom: lazy,
//             correct, and nearly free after the first call. Package-level vars are the "eager"
//             version: Go initializes them once, before main, on one goroutine.
//             A panic inside sync.Once's function still counts as "done"; OnceValue re-panics
//             on every later call.

type Config struct{ Name string }

// Eager: built during package initialization. Simple and safe, but not lazy.
var eagerConfig = &Config{Name: "eager"}

func EagerConfig() *Config { return eagerConfig }

// Preferred: sync.OnceValue runs the function once, the first time it is called.
var onceConfig = sync.OnceValue(func() *Config { return &Config{Name: "once"} })

func OnceConfig() *Config { return onceConfig() }

// NaiveLazy is BROKEN: check-then-act race. Two goroutines can both see nil.
type NaiveLazy[T any] struct {
	New func() *T
	v   *T
}

func (l *NaiveLazy[T]) Get() *T {
	if l.v == nil {
		l.v = l.New()
	}
	return l.v
}

// DoubleChecked is correct double-checked locking. The atomic load is REQUIRED.
type DoubleChecked[T any] struct {
	New func() *T
	mu  sync.Mutex
	p   atomic.Pointer[T]
}

func (d *DoubleChecked[T]) Get() *T {
	if v := d.p.Load(); v != nil { // fast path: one atomic read, no lock
		return v
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if v := d.p.Load(); v != nil { // second check: someone may have won the race
		return v
	}
	v := d.New()
	d.p.Store(v) // publishes a fully built object
	return v
}
