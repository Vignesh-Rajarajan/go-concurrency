package parallel

import (
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- Sum ---

func TestSum_matchesFormula(t *testing.T) {
	cases := []struct {
		from, to int64
		workers  int
	}{
		{1, 1_000_000, 8},
		{1, 10, 64},  // more workers than numbers
		{-50, 50, 3}, // negatives cancel out
		{7, 7, 4},    // one number
		{10, 1, 4},   // empty range
		{1, 1001, 7}, // length not divisible by workers
	}
	for _, c := range cases {
		want := int64(0)
		if c.from <= c.to {
			want = (c.from + c.to) * (c.to - c.from + 1) / 2
		}
		if got := Sum(c.from, c.to, c.workers); got != want {
			t.Errorf("Sum(%d, %d, %d) = %d, want %d", c.from, c.to, c.workers, got, want)
		}
	}
}

// --- MergeSort ---

func TestMergeSort_matchesSlicesSort(t *testing.T) {
	for _, n := range []int{0, 1, 2, Threshold - 1, Threshold, 3*Threshold + 17, 200_000} {
		a := make([]int, n)
		for i := range a {
			a[i] = rand.IntN(1000) - 500 // duplicates and negatives
		}
		want := slices.Clone(a)
		slices.Sort(want)
		MergeSort(a)
		if !slices.Equal(a, want) {
			t.Fatalf("n=%d: not sorted", n)
		}
	}
}

func TestMergeSort_alreadySortedAndReversed(t *testing.T) {
	n := 10 * Threshold
	asc, desc := make([]int, n), make([]int, n)
	for i := range n {
		asc[i], desc[i] = i, n-i
	}
	MergeSort(asc)
	MergeSort(desc)
	if !slices.IsSorted(asc) || !slices.IsSorted(desc) {
		t.Fatal("not sorted")
	}
}

// --- WebCrawler ---

type fakeWeb struct {
	links    map[string][]string
	inFlight atomic.Int32
	maxSeen  atomic.Int32
	mu       sync.Mutex
	fetched  map[string]int
}

func (w *fakeWeb) GetURLs(url string) []string {
	n := w.inFlight.Add(1)
	for {
		m := w.maxSeen.Load()
		if n <= m || w.maxSeen.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond) // pretend this is the network
	w.inFlight.Add(-1)
	w.mu.Lock()
	w.fetched[url]++
	w.mu.Unlock()
	return w.links[url]
}

func newFakeWeb() *fakeWeb {
	return &fakeWeb{fetched: map[string]int{}, links: map[string][]string{
		"http://news.yahoo.com/news/topics/": {"http://news.yahoo.com/news", "http://news.yahoo.com/news/topics/"},
		"http://news.yahoo.com/news":         {"http://news.yahoo.com", "http://news.google.com"},
		"http://news.yahoo.com":              {"http://news.yahoo.com/us", "http://news.yahoo.com/news"},
		"http://news.yahoo.com/us":           {"http://news.yahoo.com/news/topics/", "http://news.yahoo.com/a"},
		"http://news.yahoo.com/a":            {"http://news.yahoo.com/b", "http://news.yahoo.com/c"},
		"http://news.yahoo.com/b":            {"http://news.yahoo.com/a"},
		"http://news.yahoo.com/c":            {"http://news.google.com/x"},
		"http://news.google.com":             {"http://news.yahoo.com/never"},
	}}
}

var wantCrawl = []string{
	"http://news.yahoo.com", "http://news.yahoo.com/a", "http://news.yahoo.com/b",
	"http://news.yahoo.com/c", "http://news.yahoo.com/news", "http://news.yahoo.com/news/topics/",
	"http://news.yahoo.com/us",
}

func TestCrawl_sameHostOnly_eachPageFetchedOnce_concurrencyBounded(t *testing.T) {
	web := newFakeWeb()
	got := Crawl("http://news.yahoo.com/news/topics/", web, 2)
	if !slices.Equal(got, wantCrawl) {
		t.Fatalf("got %v", got)
	}
	for url, n := range web.fetched {
		if n != 1 {
			t.Errorf("%s fetched %d times", url, n)
		}
	}
	if web.maxSeen.Load() > 2 {
		t.Fatalf("%d fetches in flight, limit 2", web.maxSeen.Load())
	}
}

func TestCrawlRecursive_sameResult(t *testing.T) {
	web := newFakeWeb()
	if got := CrawlRecursive("http://news.yahoo.com/news/topics/", web); !slices.Equal(got, wantCrawl) {
		t.Fatalf("got %v", got)
	}
}

func TestCrawl_noLinks_returnsStartOnly(t *testing.T) {
	web := &fakeWeb{fetched: map[string]int{}, links: map[string][]string{}}
	if got := Crawl("http://a.com/x", web, 4); !slices.Equal(got, []string{"http://a.com/x"}) {
		t.Fatalf("got %v", got)
	}
}

func TestHostOf(t *testing.T) {
	cases := map[string]string{
		"http://news.yahoo.com/a/b": "news.yahoo.com",
		"http://news.yahoo.com":     "news.yahoo.com",
		"https://x.org/":            "x.org",
	}
	for in, want := range cases {
		if got := hostOf(in); got != want {
			t.Errorf("hostOf(%q) = %q, want %q", in, got, want)
		}
	}
}
