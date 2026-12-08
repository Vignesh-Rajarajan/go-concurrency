package ordering

// PROBLEM   : LeetCode 1115. Goroutine A prints "foo" n times and goroutine B prints "bar" n
//
//	times. Output must be "foobar" n times.
//
// PATTERN   : Semaphore ping-pong. Two gates; exactly one starts open.
// STATE     : fooGate(open), barGate(closed)
// GUARD     : Foo waits on fooGate, Bar waits on barGate
// SIGNAL    : Foo opens barGate, Bar opens fooGate
// PITFALL   : Opening both gates at the start, which lets "foofoo" happen.
// FOLLOW-UP : With UNBUFFERED channels the handoff is a rendezvous: the sender waits for the
//
//	receiver. Here capacity 1 lets the releaser move on without waiting.
type FooBar struct {
	n                int
	fooGate, barGate gate
}

func NewFooBar(n int) *FooBar {
	return &FooBar{n: n, fooGate: newGate(true), barGate: newGate(false)}
}

func (f *FooBar) Foo(printFoo func()) {
	for range f.n {
		f.fooGate.acquire()
		printFoo()
		f.barGate.release()
	}
}

func (f *FooBar) Bar(printBar func()) {
	for range f.n {
		f.barGate.acquire()
		printBar()
		f.fooGate.release()
	}
}
