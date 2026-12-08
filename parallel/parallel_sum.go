package parallel

import "sync"

// PROBLEM   : Sum the range [from, to] faster by splitting it across goroutines.
// PATTERN   : PARTITION -> compute independently -> JOIN -> combine. Each goroutine writes ONLY
//
//	its own slot, so no locking is needed. wg.Wait() makes the results visible.
//
// PITFALL   : All goroutines adding to one shared total (needs a lock or atomic, and is slow from
//
//	contention). Partial results in adjacent slice slots also cause FALSE SHARING
//	(same cache line) if they are written in a hot loop. Here each goroutine sums into
//	a local variable and writes its slot ONCE, which avoids both.
//
// FOLLOW-UP : Amdahl's law: speedup <= 1 / (serial + parallel/N). Goroutine start-up is cheap
//
//	(~1 µs) but not free, so tiny inputs are faster sequentially.
//	CPU-bound work cannot use more than GOMAXPROCS cores at once.
func Sum(from, to int64, workers int) int64 {
	if from > to {
		return 0
	}
	length := to - from + 1
	parts := int(min(int64(workers), length))
	partial := make([]int64, parts)
	chunk := length / int64(parts)

	var wg sync.WaitGroup
	for p := range parts {
		lo := from + int64(p)*chunk
		hi := lo + chunk - 1
		if p == parts-1 {
			hi = to // the last part takes the remainder
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			var s int64
			for v := lo; v <= hi; v++ {
				s += v
			}
			partial[p] = s // each goroutine writes its own slot
		}()
	}
	wg.Wait()

	var total int64
	for _, s := range partial {
		total += s
	}
	return total
}
