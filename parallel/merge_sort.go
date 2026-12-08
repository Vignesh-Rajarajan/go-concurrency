package parallel

import (
	"slices"
	"sync"
)

// PROBLEM   : Merge sort using several cores.
// PATTERN   : FORK/JOIN (divide and conquer). Split until the piece is small (Threshold), sort
//             that piece sequentially, then merge. Fork ONE half onto a new goroutine and do the
//             other half yourself (Java's invokeAll(left, right)).
// PITFALL   : A goroutine for EVERY split (down to single elements) makes ~2n goroutines; the
//             scheduling cost dominates the work. Always use a cutoff threshold.
// FOLLOW-UP : Go has no ForkJoinPool. The runtime scheduler already work-steals between Ps
//             (logical processors), so plain goroutines + a threshold behave like fork/join.
//             slices.Sort is single-threaded (pdqsort).

const Threshold = 1 << 11

func MergeSort(a []int) {
	if len(a) < 2 {
		return
	}
	sortRange(a, make([]int, len(a)))
}

// sortRange sorts a, using scratch (same length) as merge space.
func sortRange(a, scratch []int) {
	if len(a) < Threshold {
		slices.Sort(a) // small piece: sort sequentially
		return
	}
	mid := len(a) / 2
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sortRange(a[:mid], scratch[:mid]) // fork: disjoint halves, so no data race
	}()
	sortRange(a[mid:], scratch[mid:]) // do the other half on this goroutine
	wg.Wait()                         // join
	merge(a, scratch, mid)
}

func merge(a, scratch []int, mid int) {
	copy(scratch, a)
	i, j, k := 0, mid, 0
	for i < mid && j < len(a) {
		if scratch[i] <= scratch[j] { // <= keeps the sort stable
			a[k] = scratch[i]
			i++
		} else {
			a[k] = scratch[j]
			j++
		}
		k++
	}
	k += copy(a[k:], scratch[i:mid])
	copy(a[k:], scratch[j:])
}
