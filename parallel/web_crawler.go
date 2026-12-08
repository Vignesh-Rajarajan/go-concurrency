package parallel

import (
	"slices"
	"strings"
	"sync"
)

// PROBLEM   : LeetCode 1242. Starting at startURL, crawl every reachable URL on the SAME HOST.
//             GetURLs() is slow (network), so fetch pages concurrently.
// PATTERN   : CONCURRENT BFS. A mutex-guarded "visited" set where claim() returning true means
//             "I own this URL". A semaphore bounds concurrent fetches, and a sync.WaitGroup is
//             the PENDING counter that tells us when all work is done.
// STATE     : visited (map + mutex), pending (WaitGroup), limit (buffered channel)
// PITFALL   : 1. "if !visited[u] { visited[u] = true }" in two steps is check-then-act. Test and
//                set under ONE lock (or use sync.Map.LoadOrStore).
//             2. Ending when the queue is empty is wrong: a running fetch may still add URLs.
//                Count pending work instead: wg.Add(1) BEFORE starting the goroutine.
//             3. Unbounded concurrency: goroutines are cheap, but the SERVER is not. Bound the
//                number of in-flight fetches, not the number of goroutines.
// FOLLOW-UP : Politeness (per-host rate limit, see design.TokenBucket), robots.txt, a
//             distributed frontier (Kafka), URL dedup with a Bloom filter, retries/timeouts
//             with context, depth limit.

type HTMLParser interface {
	GetURLs(url string) []string
}

type visitedSet struct {
	mu   sync.Mutex
	seen map[string]bool
}

// claim marks url as seen and reports whether this caller was the first.
func (v *visitedSet) claim(url string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.seen[url] {
		return false
	}
	v.seen[url] = true
	return true
}

func (v *visitedSet) sorted() []string {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]string, 0, len(v.seen))
	for u := range v.seen {
		out = append(out, u)
	}
	slices.Sort(out)
	return out
}

// Crawl fetches at most maxInFlight pages at a time. The result is sorted.
func Crawl(startURL string, parser HTMLParser, maxInFlight int) []string {
	host := hostOf(startURL)
	visited := &visitedSet{seen: map[string]bool{}}
	limit := make(chan struct{}, maxInFlight)
	var pending sync.WaitGroup

	var visit func(url string)
	visit = func(url string) {
		defer pending.Done()
		limit <- struct{}{} // acquire a fetch slot
		next := parser.GetURLs(url)
		<-limit // release it before spawning children: do not hold it while waiting
		for _, u := range next {
			if hostOf(u) == host && visited.claim(u) {
				pending.Add(1) // count BEFORE starting
				go visit(u)
			}
		}
	}

	visited.claim(startURL)
	pending.Add(1)
	go visit(startURL)
	pending.Wait()
	return visited.sorted()
}

// CrawlRecursive is the short version: one goroutine per URL, joined by a WaitGroup per level.
// It is fine for small graphs; it does not limit how many fetches run at once.
func CrawlRecursive(startURL string, parser HTMLParser) []string {
	host := hostOf(startURL)
	visited := &visitedSet{seen: map[string]bool{startURL: true}}
	var crawl func(string)
	crawl = func(url string) {
		var wg sync.WaitGroup
		for _, u := range parser.GetURLs(url) {
			if hostOf(u) == host && visited.claim(u) {
				wg.Add(1)
				go func() {
					defer wg.Done()
					crawl(u)
				}()
			}
		}
		wg.Wait()
	}
	crawl(startURL)
	return visited.sorted()
}

// hostOf turns "http://news.yahoo.com/a/b" into "news.yahoo.com".
func hostOf(url string) string {
	rest := url
	if i := strings.Index(url, "://"); i >= 0 {
		rest = url[i+3:]
	}
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		return rest[:i]
	}
	return rest
}
