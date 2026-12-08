package ordering

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"concurrency/internal/testkit"
)

func shuffled(tasks ...func()) []func() {
	rand.Shuffle(len(tasks), func(i, j int) { tasks[i], tasks[j] = tasks[j], tasks[i] })
	return tasks
}

func TestPrintInOrder_anyStartOrder_printsFirstSecondThird(t *testing.T) {
	for range 50 {
		p := NewPrintInOrder()
		var out testkit.Recorder[string]
		testkit.RunConcurrently(t, shuffled(
			func() { p.Third(func() { out.Add("third") }) },
			func() { p.Second(func() { out.Add("second") }) },
			func() { p.First(func() { out.Add("first") }) },
		)...)
		if got := out.Items(); !slices.Equal(got, []string{"first", "second", "third"}) {
			t.Fatalf("got %v", got)
		}
	}
}

func TestPrintInOrder_thirdAlone_blocksUntilSecond(t *testing.T) {
	p := NewPrintInOrder()
	done := testkit.Go(func() { p.Third(func() {}) })
	testkit.AssertBlocked(t, done, "third must wait for second")
	p.First(func() {})
	testkit.AssertBlocked(t, done, "third must still wait for second")
	p.Second(func() {})
	testkit.AwaitDone(t, done, "third should run after second")
}

func TestFooBar_alternatesNTimes(t *testing.T) {
	const n = 100
	f := NewFooBar(n)
	var out testkit.Recorder[string]
	testkit.RunConcurrently(t,
		func() { f.Bar(func() { out.Add("bar") }) },
		func() { f.Foo(func() { out.Add("foo") }) },
	)
	if got := strings.Join(out.Items(), ""); got != strings.Repeat("foobar", n) {
		t.Fatalf("got %q...", got[:min(len(got), 40)])
	}
}

func TestOddEvenPrinter_bothImplementations_print1ToNInOrder(t *testing.T) {
	const n = 101
	impls := map[string]Printer{
		"semaphore": NewSemaphorePrinter(n),
		"monitor":   NewMonitorPrinter(n),
	}
	for name, p := range impls {
		t.Run(name, func(t *testing.T) {
			var out testkit.Recorder[int]
			testkit.RunConcurrently(t, func() { p.PrintEven(out.Add) }, func() { p.PrintOdd(out.Add) })
			got := out.Items()
			for i, v := range got {
				if v != i+1 {
					t.Fatalf("position %d has %d: %v", i, v, got)
				}
			}
			if len(got) != n {
				t.Fatalf("printed %d numbers, want %d", len(got), n)
			}
		})
	}
}

func TestZeroEvenOdd_printsZeroBetweenEachNumber(t *testing.T) {
	for _, n := range []int{1, 2, 5, 10} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			z := NewZeroEvenOdd(n)
			var out testkit.Recorder[int]
			testkit.RunConcurrently(t, shuffled(
				func() { z.Odd(out.Add) },
				func() { z.Even(out.Add) },
				func() { z.Zero(out.Add) },
			)...)
			var want []int
			for i := 1; i <= n; i++ {
				want = append(want, 0, i)
			}
			if got := out.Items(); !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestFizzBuzz_fourGoroutines_printCorrectSequence(t *testing.T) {
	const n = 30
	f := NewFizzBuzz(n)
	var out testkit.Recorder[string]
	testkit.RunConcurrently(t, shuffled(
		func() { f.Fizz(func() { out.Add("fizz") }) },
		func() { f.Buzz(func() { out.Add("buzz") }) },
		func() { f.FizzBuzz(func() { out.Add("fizzbuzz") }) },
		func() { f.Number(func(i int) { out.Add(strconv.Itoa(i)) }) },
	)...)
	got := out.Items()
	for i := 1; i <= n; i++ {
		want := strconv.Itoa(i)
		switch {
		case i%15 == 0:
			want = "fizzbuzz"
		case i%3 == 0:
			want = "fizz"
		case i%5 == 0:
			want = "buzz"
		}
		if got[i-1] != want {
			t.Fatalf("position %d: got %q, want %q (all: %v)", i, got[i-1], want, got)
		}
	}
}

func TestH2O_anyArrivalOrder_everyTripleIsTwoHOneO(t *testing.T) {
	const molecules = 50
	h := NewH2O()
	var out testkit.Recorder[byte]
	var tasks []func()
	for range molecules {
		tasks = append(tasks,
			func() { h.Hydrogen(func() { out.Add('H') }) },
			func() { h.Hydrogen(func() { out.Add('H') }) },
			func() { h.Oxygen(func() { out.Add('O') }) },
		)
	}
	testkit.RunConcurrently(t, shuffled(tasks...)...)
	got := out.Items()
	for i := 0; i < len(got); i += 3 {
		triple := string(got[i : i+3])
		if strings.Count(triple, "H") != 2 || strings.Count(triple, "O") != 1 {
			t.Fatalf("molecule %d is %q", i/3, triple)
		}
	}
}
