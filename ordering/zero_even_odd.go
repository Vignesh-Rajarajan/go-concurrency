package ordering

// PROBLEM   : LeetCode 1116. Three goroutines print "0 1 0 2 0 3 ... 0 n".
// PATTERN   : Semaphore baton with a ROUTER. The zero goroutine decides who goes next.
// STATE     : zeroGate(open), oddGate(closed), evenGate(closed)
// GUARD     : each goroutine acquires its own gate
// SIGNAL    : zero releases odd or even based on i; odd and even always hand back to zero
type ZeroEvenOdd struct {
	n                           int
	zeroGate, oddGate, evenGate gate
}

func NewZeroEvenOdd(n int) *ZeroEvenOdd {
	return &ZeroEvenOdd{n: n, zeroGate: newGate(true), oddGate: newGate(false), evenGate: newGate(false)}
}

func (z *ZeroEvenOdd) Zero(printNumber func(int)) {
	for i := 1; i <= z.n; i++ {
		z.zeroGate.acquire()
		printNumber(0)
		if i%2 == 0 {
			z.evenGate.release()
		} else {
			z.oddGate.release()
		}
	}
}

func (z *ZeroEvenOdd) Even(printNumber func(int)) {
	for i := 2; i <= z.n; i += 2 {
		z.evenGate.acquire()
		printNumber(i)
		z.zeroGate.release()
	}
}

func (z *ZeroEvenOdd) Odd(printNumber func(int)) {
	for i := 1; i <= z.n; i += 2 {
		z.oddGate.acquire()
		printNumber(i)
		z.zeroGate.release()
	}
}
