package ordering

import "sync"

// PROBLEM   : LeetCode 1195. Four goroutines (fizz, buzz, fizzbuzz, number) together print 1..n
//
//	FizzBuzz-style, in order.
//
// PATTERN   : Shared counter + "is it my turn?" predicate per goroutine (monitor recipe).
//
//	This GENERALIZES every ordering problem: K goroutines, one counter, K predicates.
//
// STATE     : current int
// GUARD     : wait while current <= n and the current number is not mine
// SIGNAL    : current++ then Broadcast (several kinds of waiters, so Signal is unsafe)
// PITFALL   : Forgetting the exit check (current > n), which leaves the others waiting forever.
type FizzBuzz struct {
	n       int
	mu      sync.Mutex
	cond    *sync.Cond
	current int // guarded by mu
}

func NewFizzBuzz(n int) *FizzBuzz {
	f := &FizzBuzz{n: n, current: 1}
	f.cond = sync.NewCond(&f.mu)
	return f
}

func (f *FizzBuzz) Fizz(printFizz func()) {
	f.loop(func(i int) bool { return i%3 == 0 && i%5 != 0 }, func(int) { printFizz() })
}

func (f *FizzBuzz) Buzz(printBuzz func()) {
	f.loop(func(i int) bool { return i%5 == 0 && i%3 != 0 }, func(int) { printBuzz() })
}

func (f *FizzBuzz) FizzBuzz(printFizzBuzz func()) {
	f.loop(func(i int) bool { return i%15 == 0 }, func(int) { printFizzBuzz() })
}

func (f *FizzBuzz) Number(printNumber func(int)) {
	f.loop(func(i int) bool { return i%3 != 0 && i%5 != 0 }, printNumber)
}

func (f *FizzBuzz) loop(mine func(int) bool, action func(int)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		for f.current <= f.n && !mine(f.current) {
			f.cond.Wait()
		}
		if f.current > f.n {
			return
		}
		action(f.current)
		f.current++
		f.cond.Broadcast()
	}
}
