package classic

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"

	"concurrency/internal/testkit"
)

// --- DiningPhilosophers ---

func TestDiningPhilosophers_bothStrategies_everyoneEatsNoDeadlock(t *testing.T) {
	for name, s := range map[string]Strategy{"limitDiners": LimitDiners, "ordered": Ordered} {
		t.Run(name, func(t *testing.T) {
			const meals = 200
			d := NewDiningPhilosophers(s)
			var forkInUse [philosophers]atomic.Bool
			var conflicts, eaten atomic.Int32
			var tasks []func()
			for p := range philosophers {
				left, right := p, (p+1)%philosophers
				take := func(f int) func() {
					return func() {
						if forkInUse[f].Swap(true) {
							conflicts.Add(1)
						}
					}
				}
				put := func(f int) func() { return func() { forkInUse[f].Store(false) } }
				tasks = append(tasks, func() {
					for range meals {
						d.WantsToEat(p, take(left), take(right), func() { eaten.Add(1) }, put(left), put(right))
					}
				})
			}
			testkit.RunConcurrently(t, tasks...)
			if conflicts.Load() != 0 {
				t.Fatalf("%d times two philosophers held the same fork", conflicts.Load())
			}
			if eaten.Load() != philosophers*meals {
				t.Fatalf("ate %d meals", eaten.Load())
			}
		})
	}
}

// --- UnisexBathroom ---

func TestUnisexBathroom_neverMixedNeverOverCapacity(t *testing.T) {
	const capacity = 3
	b := NewUnisexBathroom(capacity)
	var mu sync.Mutex
	inside := map[Gender]int{}
	var violations atomic.Int32
	var tasks []func()
	for i := range 60 {
		g := Male
		if i%2 == 0 {
			g = Female
		}
		tasks = append(tasks, func() {
			b.UseBathroom(g, func() {
				mu.Lock()
				inside[g]++
				if inside[Male] > 0 && inside[Female] > 0 || inside[g] > capacity {
					violations.Add(1)
				}
				mu.Unlock()
				mu.Lock()
				inside[g]--
				mu.Unlock()
			})
		})
	}
	testkit.RunConcurrently(t, tasks...)
	if violations.Load() != 0 {
		t.Fatalf("%d violations", violations.Load())
	}
}

func TestUnisexBathroom_otherGenderWaitsUntilEmpty(t *testing.T) {
	b := NewUnisexBathroom(3)
	release := make(chan struct{})
	entered := make(chan struct{})
	man := testkit.Go(func() { b.UseBathroom(Male, func() { close(entered); <-release }) })
	<-entered
	woman := testkit.Go(func() { b.UseBathroom(Female, func() {}) })
	testkit.AssertBlocked(t, woman, "a woman must wait while a man is inside")
	other := testkit.Go(func() { b.UseBathroom(Male, func() {}) })
	testkit.AwaitDone(t, other, "another man may enter")
	close(release)
	testkit.AwaitDone(t, man, "man leaves")
	testkit.AwaitDone(t, woman, "woman enters once it is empty")
}

func TestUnisexBathroom_full_sameGenderWaits(t *testing.T) {
	b := NewUnisexBathroom(1)
	release := make(chan struct{})
	entered := make(chan struct{})
	first := testkit.Go(func() { b.UseBathroom(Female, func() { close(entered); <-release }) })
	<-entered
	second := testkit.Go(func() { b.UseBathroom(Female, func() {}) })
	testkit.AssertBlocked(t, second, "capacity 1 is full")
	close(release)
	testkit.AwaitDone(t, first, "first leaves")
	testkit.AwaitDone(t, second, "second enters")
}

// --- BarberShop ---

func TestBarberShop_chairsFull_customerLeaves_othersServed(t *testing.T) {
	shop := NewBarberShop(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	cutting := make(chan struct{}, 10)
	barber := testkit.Go(func() {
		_ = shop.RunBarber(ctx, func() { cutting <- struct{}{}; <-release })
	})

	var served atomic.Int32
	walkIn := func() {
		if shop.CustomerWalksIn() {
			served.Add(1)
		}
	}
	c1 := testkit.Go(walkIn)
	<-cutting // customer 1 is in the barber chair; the barber is busy
	c2, c3 := testkit.Go(walkIn), testkit.Go(walkIn)
	testkit.Eventually(t, func() bool { return shop.WaitingCustomers() == 2 }, "two customers waiting")

	if shop.CustomerWalksIn() {
		t.Fatal("all chairs taken: the 4th customer must leave")
	}
	close(release) // let every haircut finish
	for _, c := range []<-chan struct{}{c1, c2, c3} {
		testkit.AwaitDone(t, c, "customer should be served")
	}
	if served.Load() != 3 {
		t.Fatalf("served %d", served.Load())
	}
	cancel()
	testkit.AwaitDone(t, barber, "barber stops when cancelled")
}

func TestBarberShop_noCustomers_barberSleepsUntilCancelled(t *testing.T) {
	shop := NewBarberShop(1)
	ctx, cancel := context.WithCancel(context.Background())
	var err error
	barber := testkit.Go(func() { err = shop.RunBarber(ctx, func() {}) })
	testkit.AssertBlocked(t, barber, "barber sleeps")
	cancel()
	testkit.AwaitDone(t, barber, "barber wakes on cancel")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

// --- UberRide ---

func TestUberRide_everyCarIsAValidMix(t *testing.T) {
	for range 20 {
		var cars testkit.Recorder[[]Party]
		u := NewUberRide(cars.Add)
		var tasks []func()
		// 8 D + 8 R = 16 riders = 4 cars. Every arrival order must work out.
		for i := range 16 {
			if i%2 == 0 {
				tasks = append(tasks, u.SeatDemocrat)
			} else {
				tasks = append(tasks, u.SeatRepublican)
			}
		}
		rand.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
		testkit.RunConcurrently(t, tasks...)
		got := cars.Items()
		if len(got) != 4 {
			t.Fatalf("%d cars left, want 4", len(got))
		}
		for _, car := range got {
			d := 0
			for _, p := range car {
				if p == Democrat {
					d++
				}
			}
			if len(car) != 4 || (d != 0 && d != 2 && d != 4) {
				t.Fatalf("invalid car %v", car)
			}
		}
	}
}

func TestUberRide_threePlusOne_carDoesNotLeave(t *testing.T) {
	var cars testkit.Recorder[[]Party]
	u := NewUberRide(cars.Add)
	riders := []<-chan struct{}{
		testkit.Go(u.SeatDemocrat), testkit.Go(u.SeatDemocrat), testkit.Go(u.SeatDemocrat),
		testkit.Go(u.SeatRepublican),
	}
	testkit.AssertBlocked(t, riders[0], "3D + 1R is not a valid car")
	if cars.Len() != 0 {
		t.Fatal("no car may leave")
	}
	riders = append(riders, testkit.Go(u.SeatRepublican)) // now 2D+2R (or 4D later) can form
	riders = append(riders, testkit.Go(u.SeatDemocrat))
	riders = append(riders, testkit.Go(u.SeatRepublican))
	riders = append(riders, testkit.Go(u.SeatRepublican))
	for _, r := range riders {
		testkit.AwaitDone(t, r, "8 riders (4D + 4R) always form two valid cars")
	}
	if cars.Len() != 2 {
		t.Fatalf("%d cars", cars.Len())
	}
}
