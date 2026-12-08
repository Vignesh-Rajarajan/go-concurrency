package ordering

// PROBLEM   : LeetCode 1117. Hydrogen and oxygen goroutines arrive in any order. Release them so
//
//	every group of 3 printed is exactly 2 H + 1 O.
//
// PATTERN   : Counting semaphores as QUOTAS. "H slots" cap H per molecule at 2; oxygen waits
//
//	for 2 "H done" permits, then refills the H quota.
//
// STATE     : hSlots (buffered chan, starts with 2 permits), hDone (starts empty)
// GUARD     : H takes an hSlot; O takes 2 hDone
// SIGNAL    : H puts into hDone; O puts 2 back into hSlots
// PITFALL   : 1. Java's acquire(2) takes both permits ATOMICALLY. Two channel receives do not:
//
//	   two oxygens could each grab one "H done" and wait forever for a second one.
//	   oxygenTurn (a 1-permit gate) lets only one oxygen collect permits at a time.
//	   (The test caught exactly this deadlock in the first port.)
//	2. Channel capacity IS the permit limit here. hSlots never holds more than 2, and
//	hDone never more than 2 (only 2 H can be past hSlots at once), so sends never block.
//
// FOLLOW-UP : A CyclicBarrier(3) + a 2-permit H semaphore + a 1-permit O semaphore is the
//
//	textbook version and handles "bond() must run with all three present".
type H2O struct {
	hSlots     chan struct{}
	hDone      chan struct{}
	oxygenTurn chan struct{} // capacity 1: makes "take 2 hDone" atomic among oxygens
}

func NewH2O() *H2O {
	h := &H2O{hSlots: make(chan struct{}, 2), hDone: make(chan struct{}, 2),
		oxygenTurn: make(chan struct{}, 1)}
	h.hSlots <- struct{}{}
	h.hSlots <- struct{}{}
	return h
}

func (h *H2O) Hydrogen(releaseHydrogen func()) {
	<-h.hSlots
	releaseHydrogen()
	h.hDone <- struct{}{}
}

func (h *H2O) Oxygen(releaseOxygen func()) {
	h.oxygenTurn <- struct{}{} // lock
	<-h.hDone
	<-h.hDone
	<-h.oxygenTurn // unlock
	releaseOxygen()
	h.hSlots <- struct{}{}
	h.hSlots <- struct{}{}
}
