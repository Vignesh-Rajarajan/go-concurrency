package basics

import (
	"bytes"
	"context"
	"strconv"
	"sync"
)

// PROBLEM   : Give each request/worker its own value (a request id, a scratch buffer, a counter)
//             without locking.
// PATTERN   : Go has NO ThreadLocal (and no goroutine IDs, on purpose). Use instead:
//               request-scoped values -> pass them, or carry them in context.Context
//               per-worker state      -> CONFINEMENT: a local variable owned by one goroutine
//               reusable scratch objs -> sync.Pool
// PITFALL   : sync.Pool has ThreadLocal's pooled-thread bug: an object you Put back still holds
//             the previous user's data. Always Reset() it (before Put or after Get).
//             Context values are for request-scoped data crossing API boundaries, NOT for
//             optional parameters. Use an unexported key type so packages cannot collide.
// FOLLOW-UP : Confinement is the cheapest synchronization: data that is not shared needs none.
//             "Do not communicate by sharing memory; share memory by communicating."

type requestIDKey struct{} // unexported type: no other package can create this key

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

func RequestIDFrom(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(requestIDKey{}).(string)
	return id, ok
}

// PerWorkerTotals: each worker counts into a LOCAL variable (confined, no locks) and writes its
// own slot once at the end. wg.Wait() makes those writes visible to us.
func PerWorkerTotals(workers, perWorker int) []int {
	totals := make([]int, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := 0
			for range perWorker {
				local++
			}
			totals[w] = local // each goroutine owns exactly one slot
		}()
	}
	wg.Wait()
	return totals
}

var bufPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

// Render formats "item-0,item-1,...,item-(n-1)" with a pooled buffer.
func Render(n int) string {
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset() // REQUIRED: the buffer may still hold the previous caller's bytes
	defer bufPool.Put(buf)
	for i := range n {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString("item-")
		buf.WriteString(strconv.Itoa(i))
	}
	return buf.String() // String() copies, so returning it after Put is safe
}
