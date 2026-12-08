package design

import (
	"context"
	"errors"
	"sync"
)

// PROBLEM   : A thread-safe account where Withdraw BLOCKS until the balance is high enough.
// PATTERN   : Monitor with one "funds changed" signal, and a context for timeouts.
// STATE     : balance
// GUARD     : Withdraw waits while balance < amount
// SIGNAL    : Deposit wakes EVERY waiter. Waiters want different amounts, so waking just one
//             could wake one that still cannot proceed while another that could stays asleep.
// PITFALL   : Checking the balance outside the lock (check-then-act race).
//             sync.Cond would work for the blocking version, but its Wait cannot time out, so
//             the Java tryWithdraw(timeout) needs something else. Here the signal is a channel
//             that Deposit CLOSES (broadcast) and replaces. A waiter grabs the current channel
//             under the lock, unlocks, then selects on it and on ctx.Done().
// FOLLOW-UP : Transfers between accounts bring back the multi-lock deadlock. See basics.Deadlock.

var ErrInvalidAmount = errors.New("amount must be > 0")

type BankAccount struct {
	mu           sync.Mutex
	balance      int64
	fundsChanged chan struct{} // closed and replaced on every deposit; guarded by mu
}

func NewBankAccount(openingBalance int64) *BankAccount {
	return &BankAccount{balance: openingBalance, fundsChanged: make(chan struct{})}
}

func (a *BankAccount) Deposit(amount int64) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.balance += amount
	close(a.fundsChanged) // wake everyone (Java's signalAll)
	a.fundsChanged = make(chan struct{})
	return nil
}

// Withdraw waits until the balance covers amount, or until ctx is done (Java's tryWithdraw
// with a timeout is just Withdraw with context.WithTimeout).
func (a *BankAccount) Withdraw(ctx context.Context, amount int64) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}
	for {
		a.mu.Lock()
		if a.balance >= amount {
			a.balance -= amount
			a.mu.Unlock()
			return nil
		}
		changed := a.fundsChanged // taken under the lock, so no Deposit can slip past unseen
		a.mu.Unlock()
		select {
		case <-changed: // loop and re-check the guard
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (a *BankAccount) Balance() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.balance
}
