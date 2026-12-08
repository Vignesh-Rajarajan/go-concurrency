package classic

// PROBLEM   : LeetCode 1226. Five philosophers and five forks. Each needs BOTH neighbouring forks
//             to eat. Philosopher p's left fork is p and right fork is (p + 1) % 5.
// PATTERN   : Deadlock avoidance for resource acquisition. Break ONE Coffman condition:
//             LimitDiners : at most 4 may TRY at once, so at least one gets both forks
//                           (breaks circular wait by capacity).
//             Ordered     : always pick up the LOWER-numbered fork first (global lock order,
//                           breaks circular wait). Same fix as basics.TransferOrdered.
// STATE     : one binary semaphore (chan, capacity 1) per fork; a 4-permit "seats" semaphore
// PITFALL   : Everyone picks up their left fork, then waits for the right one. Deadlock.
// FOLLOW-UP : Starvation is still possible. Fixes: a FIFO queue/waiter, or Chandy/Misra (dirty forks).

type Strategy int

const (
	LimitDiners Strategy = iota
	Ordered
)

const philosophers = 5

type DiningPhilosophers struct {
	strategy Strategy
	forks    [philosophers]chan struct{}
	seats    chan struct{}
}

func NewDiningPhilosophers(strategy Strategy) *DiningPhilosophers {
	d := &DiningPhilosophers{strategy: strategy, seats: make(chan struct{}, philosophers-1)}
	for i := range d.forks {
		d.forks[i] = make(chan struct{}, 1)
	}
	return d
}

func (d *DiningPhilosophers) WantsToEat(philosopher int,
	pickLeftFork, pickRightFork, eat, putLeftFork, putRightFork func()) {

	left, right := philosopher, (philosopher+1)%philosophers
	first, second := left, right
	if d.strategy == Ordered && right < left {
		first, second = right, left
	}

	if d.strategy == LimitDiners {
		d.seats <- struct{}{}
		defer func() { <-d.seats }()
	}
	d.forks[first] <- struct{}{} // pick up = lock
	defer func() { <-d.forks[first] }()
	d.forks[second] <- struct{}{}
	defer func() { <-d.forks[second] }()

	pickLeftFork()
	pickRightFork()
	eat()
	putLeftFork()
	putRightFork()
}
