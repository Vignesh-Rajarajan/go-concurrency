package ordering

// PROBLEM   : LeetCode 1114. Three goroutines call First(), Second() and Third() in any order.
//
//	Output must be "first second third".
//
// PATTERN   : Semaphore baton. "Acquire MY gate, do work, release the NEXT gate."
// STATE     : one gate per step after the first, each starting closed
// GUARD     : Second waits on secondGate; Third waits on thirdGate
// SIGNAL    : First releases secondGate; Second releases thirdGate
// PITFALL   : Starting a gate open, or releasing the wrong gate.
// FOLLOW-UP : Each step happens once, so close(ch) works too: closing is a one-shot broadcast
//
//	(Java's CountDownLatch(1)). Use gates when the pattern repeats.
type PrintInOrder struct {
	secondGate, thirdGate gate
}

func NewPrintInOrder() *PrintInOrder {
	return &PrintInOrder{secondGate: newGate(false), thirdGate: newGate(false)}
}

func (p *PrintInOrder) First(printFirst func()) {
	printFirst()
	p.secondGate.release()
}

func (p *PrintInOrder) Second(printSecond func()) {
	p.secondGate.acquire()
	printSecond()
	p.thirdGate.release()
}

func (p *PrintInOrder) Third(printThird func()) {
	p.thirdGate.acquire()
	printThird()
}
