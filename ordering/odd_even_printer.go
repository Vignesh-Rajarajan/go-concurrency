package ordering

import "sync"

// PROBLEM   : Two goroutines print 1..n in order. One prints the odd numbers, the other the even.
// PATTERN   : Turn-taking, shown both ways so you can compare:
//             (a) the SEMAPHORE baton (channels), and
//             (b) the MONITOR recipe: lock; for !myTurn { cond.Wait() }; act; change; Broadcast.
// STATE     : (a) oddGate / evenGate   (b) next int
// GUARD     : (b) odd waits while next is even; even waits while next is odd
// SIGNAL    : (b) Broadcast after next++
// PITFALL   : `if` instead of `for` around cond.Wait() (spurious wakeups, and the state can change
//             before you get the lock back). Signal() when more than one kind of waiter exists.
//             cond.Wait() without holding cond.L: unlike Java, Go does not always detect this; it
//             can fail with "sync: unlock of unlocked mutex" or silently misbehave.

type Printer interface {
	PrintOdd(out func(int))
	PrintEven(out func(int))
}

// SemaphorePrinter is (a).
type SemaphorePrinter struct {
	n                 int
	oddGate, evenGate gate
}

func NewSemaphorePrinter(n int) *SemaphorePrinter {
	return &SemaphorePrinter{n: n, oddGate: newGate(true), evenGate: newGate(false)}
}

func (p *SemaphorePrinter) PrintOdd(out func(int)) {
	for i := 1; i <= p.n; i += 2 {
		p.oddGate.acquire()
		out(i)
		p.evenGate.release()
	}
}

func (p *SemaphorePrinter) PrintEven(out func(int)) {
	for i := 2; i <= p.n; i += 2 {
		p.evenGate.acquire()
		out(i)
		p.oddGate.release()
	}
}

// MonitorPrinter is (b): STATE = next, GUARD = parity matches, SIGNAL = Broadcast.
type MonitorPrinter struct {
	n    int
	mu   sync.Mutex
	cond *sync.Cond
	next int // guarded by mu
}

func NewMonitorPrinter(n int) *MonitorPrinter {
	p := &MonitorPrinter{n: n, next: 1}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *MonitorPrinter) PrintOdd(out func(int))  { p.print(out, 1) }
func (p *MonitorPrinter) PrintEven(out func(int)) { p.print(out, 0) }

func (p *MonitorPrinter) print(out func(int), parity int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for {
		for p.next <= p.n && p.next%2 != parity { // GUARD (always a loop)
			p.cond.Wait() // atomically unlocks mu, sleeps, re-locks mu before returning
		}
		if p.next > p.n {
			return
		}
		out(p.next)
		p.next++           // change STATE
		p.cond.Broadcast() // SIGNAL
	}
}
