package classic

import (
	"context"
	"sync"

	"concurrency/internal/sema"
)

// PROBLEM   : Sleeping barber. One barber, N waiting chairs. A customer who finds every chair
//
//	taken leaves. The barber sleeps when nobody is waiting.
//
// PATTERN   : RENDEZVOUS with paired semaphores. Each handshake step is "I signal you, then I
//
//	wait for you":
//	  customer: customerArrived.Release -> barberReady.Acquire
//	  barber  : customerArrived.Acquire -> barberReady.Release
//	  barber  : haircutDone.Release     -> customerLeft.Acquire
//	  customer: haircutDone.Acquire     -> customerLeft.Release
//
// STATE     : waitingCustomers (guarded by mu), 4 semaphores starting at 0
// PITFALL   : Checking and incrementing waitingCustomers without the lock lets the chairs overflow.
// FOLLOW-UP : Several barbers: the same code with several barber goroutines works, because the
//
//	semaphores pair them up. In Go you could also model each step as an UNBUFFERED
//	channel send, which is a built-in rendezvous.
//
// JAVA -> GO: "runs until the thread is interrupted" becomes "runs until ctx is cancelled".
type BarberShop struct {
	chairs           int
	mu               sync.Mutex
	waitingCustomers int // guarded by mu

	customerArrived, barberReady, haircutDone, customerLeft *sema.Semaphore
}

func NewBarberShop(chairs int) *BarberShop {
	return &BarberShop{
		chairs:          chairs,
		customerArrived: sema.New(0),
		barberReady:     sema.New(0),
		haircutDone:     sema.New(0),
		customerLeft:    sema.New(0),
	}
}

// RunBarber serves customers until ctx is cancelled while the barber is asleep.
func (s *BarberShop) RunBarber(ctx context.Context, cutHair func()) error {
	bg := context.Background()
	for {
		if err := s.customerArrived.Acquire(ctx, 1); err != nil { // sleep until a customer arrives
			return err
		}
		s.barberReady.Release(1) // call the next customer to the chair
		cutHair()
		s.haircutDone.Release(1)
		_ = s.customerLeft.Acquire(bg, 1) // wait for the chair to be free
	}
}

// CustomerWalksIn returns true if the customer got a haircut, false if every chair was taken.
func (s *BarberShop) CustomerWalksIn() bool {
	bg := context.Background()
	s.mu.Lock()
	if s.waitingCustomers == s.chairs {
		s.mu.Unlock()
		return false
	}
	s.waitingCustomers++
	s.mu.Unlock()

	s.customerArrived.Release(1)
	_ = s.barberReady.Acquire(bg, 1)

	s.mu.Lock()
	s.waitingCustomers-- // moved from a waiting chair to the barber chair
	s.mu.Unlock()

	_ = s.haircutDone.Acquire(bg, 1)
	s.customerLeft.Release(1)
	return true
}

func (s *BarberShop) WaitingCustomers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waitingCustomers
}
