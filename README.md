# Concurrency in Go — interview study guide

A Go port of the Java `multithreading` package from the `Problems` repo. The problems, order and
file headers match the Java version. The code is written the way Go does it, not translated line
by line. Where Go differs from Java, the file header says so under `JAVA -> GO`.

```sh
go test ./...                 # all tests
go test -race ./...           # ALWAYS run concurrency code under the race detector
go test -race -count=20 ./... # repeat, to shake out rare interleavings
go test -run TestH2O -v ./ordering
```

Needs Go 1.24+. Uses only the standard library.

## The one pattern to remember: **S-G-S (State, Guard, Signal)**

| | Question to ask | Example (bounded queue) |
|---|---|---|
| **S**tate | What shared data changes? | `items`, `size` |
| **G**uard | What must be true before *I* can act? | producer: `size < capacity` |
| **S**ignal | After I act, who might now be able to go? | wake consumers |

Go gives you three ways to write it:

```go
// 1. Monitor: sync.Mutex + sync.Cond      // 2. Channel: the runtime does S-G-S for you
mu.Lock()                                  ch := make(chan T, capacity)
for !guard { cond.Wait() }                 ch <- v      // blocks while full
mutate(state)                              v := <-ch    // blocks while empty
cond.Broadcast()
mu.Unlock()

// 3. Close-to-broadcast: when the wait must also honour a timeout / cancellation
mu.Lock(); if guard { act; mu.Unlock(); return }; ch := changed; mu.Unlock()
select { case <-ch: /* re-check */ case <-ctx.Done(): return ctx.Err() }
// the signaller: close(changed); changed = make(chan struct{})
```

**Rules that catch most bugs:**
1. `for`, never `if`, around `cond.Wait()`.
2. `Broadcast()` when waiters wait for *different* things. `Signal()` only when every waiter waits for the same thing.
3. Never block (I/O, sleep, a channel op, another lock, a user callback) while holding a mutex.
4. Every goroutine you start needs a way to stop (`ctx.Done()`, a closed channel). Leaked goroutines are never collected.
5. Only the sender closes a channel, exactly once, after all sends are done. Sending on a closed channel panics.
6. A panic in any goroutine crashes the whole program. `recover` only works in the goroutine that panicked.

Every file starts with the same header so you can revise quickly:
`PROBLEM · PATTERN · STATE · GUARD · SIGNAL · PITFALL · FOLLOW-UP` (+ `JAVA -> GO` where useful).

## Map: problem → pattern

| # | Package | Pattern | Files |
|---|---|---|---|
| 1 | `basics` | Atomicity, deadlock, lifecycle, futures, confinement, safe publication | `race_condition`, `deadlock`, `lifecycle`, `futures`, `context_values`, `singletons` |
| 2 | `ordering` | **Channel baton** ("receive mine, work, send next"); **shared counter + predicate** (Cond) | `print_in_order`, `foo_bar`, `odd_even_printer`, `zero_even_odd`, `fizz_buzz`, `h2o` |
| 3 | `primitives` | Build the tools yourself with S-G-S | `non_reentrant_lock`, `reentrant_lock`, `counting_semaphore`, `read_write_lock`, `count_down_latch`, `cyclic_barrier` |
| 4 | `producerconsumer` | Bounded buffer, two guards; shutdown with poison pill vs `close(ch)` | `bounded_queue`, `two_cond_queue`, `chan_queue`, `pipeline` |
| 5 | `classic` | Lock ordering, compound guards, rendezvous, leader election | `dining_philosophers`, `unisex_bathroom`, `barber_shop`, `uber_ride` |
| 6 | `design` | System-design building blocks | `token_bucket`, `deferred_callback_executor`, `hit_counter`, `async_to_sync`, `bank_account` |
| 7 | `parallel` | Partition → compute → join; fork/join; concurrent BFS | `parallel_sum`, `merge_sort`, `web_crawler` |

### Java class → Go file

| Java | Go |
|---|---|
| `RaceCondition` | `basics/race_condition.go` (`LongAdderCounter` → `ShardedCounter`) |
| `Deadlock` | `basics/deadlock.go` (account locks are 1-slot channels so the deadlock can be cancelled) |
| `ThreadLifecycle` | `basics/lifecycle.go` (start/join/interrupt/daemon → `go`/done channel/`context`/leaks) |
| `FuturesAndExecutors` | `basics/futures.go` (`Future` → `<-chan Result[T]`, `ExecutorService` → `Pool`) |
| `ThreadLocalDemo` | `basics/context_values.go` (no goroutine-local storage: context, confinement, `sync.Pool`) |
| `Singletons` | `basics/singletons.go` (holder idiom → `sync.OnceValue`) |
| `PrintInOrder`, `FooBar`, `OddEvenPrinter`, `ZeroEvenOdd`, `FizzBuzzMultithreaded`, `H2O` | `ordering/*.go` |
| `NonReentrantLock`, `SimpleReentrantLock` | `primitives/non_reentrant_lock.go`, `reentrant_lock.go` (explicit `Owner`: Go has no goroutine identity) |
| `CountingSemaphore` | `primitives/counting_semaphore.go` (+ the idiomatic `ChanSemaphore`) |
| `ReadWriteLock`, `SimpleCountDownLatch`, `SimpleCyclicBarrier` | `primitives/read_write_lock.go`, `count_down_latch.go`, `cyclic_barrier.go` |
| `BoundedBlockingQueue` | `producerconsumer/bounded_queue.go` |
| `BoundedBlockingQueueWithConditions` | `producerconsumer/two_cond_queue.go` + `chan_queue.go` (timed offer/poll) |
| `PoisonPillPipeline` | `producerconsumer/pipeline.go` (`RunPoisonPill` and the Go idiom `RunWithClose`) |
| `DiningPhilosophers`, `UnisexBathroom`, `BarberShop`, `UberRide` | `classic/*.go` |
| `TokenBucketRateLimiter`, `DeferredCallbackExecutor`, `HitCounter`, `AsyncToSync`, `BankAccount` | `design/*.go` |
| `ParallelSum`, `ParallelMergeSort`, `WebCrawler` | `parallel/*.go` |

## Picking the right tool

| Need | Java | Go |
|---|---|---|
| Make a compound action atomic | `synchronized` / `ReentrantLock` | `sync.Mutex` (or `sync/atomic` for one variable) |
| Wait for a condition | `wait/notifyAll`, `Condition` | `sync.Cond`, or a channel you close to broadcast |
| Strict turn-taking | `Semaphore(0/1)` baton | `chan struct{}` of capacity 1 |
| Limit concurrency to N | `Semaphore(N)` | `make(chan struct{}, N)` |
| Wait once for N events | `CountDownLatch` | `sync.WaitGroup`, or `close(done)` |
| N goroutines meet repeatedly | `CyclicBarrier` | build one (`primitives/cyclic_barrier.go`) |
| Hand work between goroutines | `BlockingQueue` | a buffered channel |
| Many readers, few writers | `ReadWriteLock` | `sync.RWMutex` |
| Run once, lazily | holder idiom | `sync.Once`, `sync.OnceValue` |
| Cancellation / timeouts | `interrupt()`, `await(timeout)` | `context.Context` + `select` |
| Run tasks, get results | `ExecutorService`, `CompletableFuture` | goroutines + channels, `errgroup` |

## How the tests are written: **Arrange → Race → Assert**

All tests use `internal/testkit`:

- **Arrange**: create the object and a thread-safe `testkit.Recorder`, `sync/atomic` values, or a mutex-guarded slice.
- **Race**: `testkit.RunConcurrently(t, tasks...)` releases every task through a start gate (a closed channel) at the same instant, and fails with "deadlock or missed signal?" after 5 s.
- **Assert**: check the *invariant* (order, exclusivity, totals), never timing.
- **Proving that something blocks**: `done := testkit.Go(fn)`, then `testkit.AssertBlocked(t, done, ...)`, then release it and `testkit.AwaitDone`. Go cannot read a goroutine's state the way Java's `Thread.getState()` can, so "still not done after 50 ms" is the evidence.
- **Time-based code** (rate limiter, hit counter) takes an injected clock, so tests are deterministic.
- **Deliberately racy demos** (`UnsafeCounter`, `NaiveLazy`) skip themselves under `-race` (`testkit.RaceEnabled`).
- Never call `t.Fatal` from a goroutine the test didn't start itself: tasks record, the test goroutine asserts.

Test names follow `TestThing_scenario_expectedResult`.

## Go-specific talking points

- **"Share memory by communicating"**: reach for channels when you are *transferring ownership* of data or signalling; reach for a mutex when you are *protecting shared state*. Both are idiomatic.
- **Memory model**: there is no `volatile`. Any unsynchronized concurrent access where one side writes is a data race, which is undefined behaviour. Happens-before edges come from channel send→receive, `close`→receive, `Unlock`→`Lock`, `wg.Done`→`wg.Wait`, `once.Do`, and atomics.
- **Scheduler**: goroutines are multiplexed M:N onto `GOMAXPROCS` OS threads, with work stealing. Blocking syscalls and network IO park the goroutine, not the thread.
- **No goroutine identity**: no `ThreadLocal`, no reentrant mutex, no "unlock by owner" check. This is deliberate. Pass context explicitly.
- **Liveness**: the runtime detects *global* deadlock only ("all goroutines are asleep"). Find partial deadlocks and leaks with goroutine dumps (`SIGQUIT`, `pprof /debug/pprof/goroutine?debug=2`) or `go.uber.org/goleak` in tests.
- **Performance**: mutex contention → sharding; false sharing → pad to 64 bytes; `sync.Pool` for allocation-heavy hot paths; Amdahl's law; `GOMAXPROCS` in containers (Go 1.25+ reads cgroup CPU limits by default).
- **Going distributed**: rate limiter → Redis + Lua; hit counter → per-second keys with TTL; crawler → distributed frontier + Bloom filter; locks → leases with fencing tokens.
