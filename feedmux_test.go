package feedmux

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// stubSource returns fixed records and counts calls, so budget and cache
// behaviour can be asserted without touching the network.
type stubSource struct {
	name  string
	recs  []Record
	err   error
	calls atomic.Int64
	delay time.Duration
}

func (s *stubSource) Name() string { return s.name }

func (s *stubSource) Fetch(ctx context.Context, query string) ([]Record, error) {
	s.calls.Add(1)
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if s.err != nil {
		return nil, s.err
	}
	return append([]Record(nil), s.recs...), nil
}

func TestMergeKeepsHigherPrioritySource(t *testing.T) {
	primary := &stubSource{name: "primary", recs: []Record{{Key: "a", Value: 1}}}
	backup := &stubSource{name: "backup", recs: []Record{{Key: "a", Value: 999}, {Key: "b", Value: 2}}}

	m := New([]Source{primary, backup})
	recs, errs, err := m.Fetch(context.Background(), "q")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	// Registration order decides, and the fetches racing must not change it.
	if recs[0].Key != "a" || recs[0].Value != 1 {
		t.Fatalf("primary should win key a, got %+v", recs[0])
	}
	if recs[1].Key != "b" || recs[1].Value != 2 {
		t.Fatalf("backup should supply key b, got %+v", recs[1])
	}
}

func TestMergePrecedenceIsDeterministicUnderRacing(t *testing.T) {
	// The primary answers slowly. Order of arrival must not change the winner.
	primary := &stubSource{name: "primary", recs: []Record{{Key: "a", Value: 1}}, delay: 30 * time.Millisecond}
	backup := &stubSource{name: "backup", recs: []Record{{Key: "a", Value: 999}}}

	m := New([]Source{primary, backup})
	for i := 0; i < 20; i++ {
		recs, _, err := m.Fetch(context.Background(), "q")
		if err != nil {
			t.Fatal(err)
		}
		if recs[0].Value != 1 {
			t.Fatalf("iteration %d: slow primary lost to fast backup", i)
		}
	}
}

func TestCustomMerge(t *testing.T) {
	a := &stubSource{name: "a", recs: []Record{{Key: "k", Value: 10}}}
	b := &stubSource{name: "b", recs: []Record{{Key: "k", Value: 30}}}
	m := New([]Source{a, b})
	m.Merge = func(existing, candidate Record) Record {
		if candidate.Value > existing.Value {
			return candidate
		}
		return existing
	}
	recs, _, err := m.Fetch(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if recs[0].Value != 30 {
		t.Fatalf("custom merge ignored: %+v", recs[0])
	}
}

func TestPartialFailureStillReturnsData(t *testing.T) {
	good := &stubSource{name: "good", recs: []Record{{Key: "a", Value: 1}}}
	bad := &stubSource{name: "bad", err: errors.New("boom")}

	m := New([]Source{good, bad})
	recs, errs, err := m.Fetch(context.Background(), "q")
	if err != nil {
		t.Fatalf("one failing source must not fail the call: %v", err)
	}
	if len(recs) != 1 {
		t.Fatalf("got %d records, want 1", len(recs))
	}
	if len(errs) != 1 {
		t.Fatalf("the failure must be reported, got %v", errs)
	}
	if got := errs[0].Error(); got == "" || !contains(got, "bad") {
		t.Fatalf("error should name the source: %v", errs[0])
	}
}

func TestAllSourcesFailing(t *testing.T) {
	a := &stubSource{name: "a", err: errors.New("x")}
	b := &stubSource{name: "b", err: errors.New("y")}
	m := New([]Source{a, b})
	_, errs, err := m.Fetch(context.Background(), "q")
	if !errors.Is(err, ErrAllFailed) {
		t.Fatalf("got %v, want ErrAllFailed", err)
	}
	if len(errs) != 2 {
		t.Fatalf("got %d errors, want 2", len(errs))
	}
}

func TestNoSources(t *testing.T) {
	m := New(nil)
	if _, _, err := m.Fetch(context.Background(), "q"); !errors.Is(err, ErrNoSources) {
		t.Fatalf("got %v, want ErrNoSources", err)
	}
}

func TestCacheAvoidsSecondFetch(t *testing.T) {
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithCache(NewMemoryCache(), time.Minute))

	first, _, err := m.Fetch(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if first[0].Cached {
		t.Fatal("first fetch must not be marked cached")
	}
	second, _, err := m.Fetch(context.Background(), "q")
	if err != nil {
		t.Fatal(err)
	}
	if !second[0].Cached {
		t.Fatal("second fetch should be served from cache and marked")
	}
	if got := src.calls.Load(); got != 1 {
		t.Fatalf("source called %d times, want 1", got)
	}
	// A different query must not hit the same entry.
	if _, _, err := m.Fetch(context.Background(), "other"); err != nil {
		t.Fatal(err)
	}
	if got := src.calls.Load(); got != 2 {
		t.Fatalf("distinct queries must not share a cache entry, calls=%d", got)
	}
}

func TestCacheExpiry(t *testing.T) {
	c := NewMemoryCache()
	now := time.Now()
	c.now = func() time.Time { return now }
	c.Set("k", []Record{{Key: "a"}}, time.Minute)

	if _, ok := c.Get("k"); !ok {
		t.Fatal("entry should be live")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.Get("k"); ok {
		t.Fatal("entry should have expired")
	}
	if dropped := c.Purge(); dropped != 1 {
		t.Fatalf("Purge dropped %d, want 1", dropped)
	}
}

func TestCacheReturnsCopy(t *testing.T) {
	// A caller mutating what it got back must not corrupt the cache.
	c := NewMemoryCache()
	c.Set("k", []Record{{Key: "a", Value: 1}}, time.Minute)

	got, _ := c.Get("k")
	got[0].Value = 999

	again, _ := c.Get("k")
	if again[0].Value != 1 {
		t.Fatalf("cache was mutated through a returned slice: %v", again[0].Value)
	}
}

func TestBudgetStopsFetching(t *testing.T) {
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithBudget("s", 2, time.Hour))

	for i := 0; i < 2; i++ {
		if _, _, err := m.Fetch(context.Background(), fmt.Sprintf("q%d", i)); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if got := m.Remaining("s"); got != 0 {
		t.Fatalf("Remaining = %d, want 0", got)
	}
	_, errs, err := m.Fetch(context.Background(), "q3")
	if !errors.Is(err, ErrAllFailed) {
		t.Fatalf("got %v, want ErrAllFailed once the budget is spent", err)
	}
	if len(errs) != 1 || !errors.Is(errs[0], ErrBudgetExhausted) {
		t.Fatalf("expected ErrBudgetExhausted, got %v", errs)
	}
	if got := src.calls.Load(); got != 2 {
		t.Fatalf("source called %d times, budget was 2", got)
	}
	if got := m.Remaining("unbudgeted"); got != -1 {
		t.Fatalf("Remaining for an unbudgeted source = %d, want -1", got)
	}
}

func TestBudgetWindowRolls(t *testing.T) {
	b := newBudget(1, time.Minute)
	now := time.Now()
	b.now = func() time.Time { return now }

	if !b.take() {
		t.Fatal("first call should be allowed")
	}
	if b.take() {
		t.Fatal("second call in the same window should be refused")
	}
	now = now.Add(2 * time.Minute)
	if !b.take() {
		t.Fatal("a new window should reset the counter")
	}
}

func TestHTTPRetriesTransientAndHashesPayload(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte(`[{"pool":"a","tvl":1}]`))
	}))
	defer srv.Close()

	f := &Fetcher{BaseDelay: time.Millisecond, MaxRetries: 5}
	resp, err := f.Get(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if resp.Attempts != 3 {
		t.Fatalf("Attempts = %d, want 3", resp.Attempts)
	}
	if resp.Hash == "" {
		t.Fatal("payload hash is required for provenance")
	}
	// Same bytes must hash the same way, or provenance is useless.
	resp2, err := f.Get(context.Background(), srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if resp2.Hash != resp.Hash {
		t.Fatalf("hash unstable: %s vs %s", resp.Hash, resp2.Hash)
	}
}

func TestHTTPDoesNotRetryPermanentFailure(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	f := &Fetcher{BaseDelay: time.Millisecond, MaxRetries: 5}
	_, err := f.Get(context.Background(), srv.URL)
	if err == nil {
		t.Fatal("404 must be an error")
	}
	var he *ErrHTTP
	if !errors.As(err, &he) || he.Status != 404 {
		t.Fatalf("got %v, want ErrHTTP 404", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("404 was retried %d times; retrying a permanent failure burns budget", got-1)
	}
}

func TestHTTPRespectsContextCancellation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	f := &Fetcher{BaseDelay: 20 * time.Millisecond, MaxRetries: 100}
	start := time.Now()
	if _, err := f.Get(ctx, srv.URL); err == nil {
		t.Fatal("expected an error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("did not stop on context cancellation, took %v", elapsed)
	}
}

func TestJSONSourceStampsProvenance(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`[{"pool":"a","tvl":100},{"pool":"b","tvl":"250.5"},{"pool":"c"}]`))
	}))
	defer srv.Close()

	var skipped int
	src := &JSONSource{
		SourceName: "stub",
		URL:        func(q string) string { return srv.URL + "?q=" + q },
		Map: func(payload []byte) ([]Record, error) {
			recs, sk, err := MapJSONPath(payload, "pool", "tvl")
			skipped = sk
			return recs, err
		},
	}
	recs, err := src.Fetch(context.Background(), "base")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	if skipped != 1 {
		t.Fatalf("skipped = %d, want 1 — malformed rows must be counted, not hidden", skipped)
	}
	// A quoted number is still a number.
	if recs[1].Value != 250.5 {
		t.Fatalf("quoted value not parsed: %v", recs[1].Value)
	}
	for _, r := range recs {
		if r.Source != "stub" || r.ResponseHash == "" || r.FetchedAt.IsZero() || r.ObservedAt.IsZero() {
			t.Fatalf("provenance incomplete: %+v", r)
		}
	}
}

func TestJSONSourceNeedsURLAndMap(t *testing.T) {
	src := &JSONSource{SourceName: "broken"}
	if _, err := src.Fetch(context.Background(), "q"); err == nil {
		t.Fatal("a source without URL/Map must fail loudly")
	}
}

func TestConcurrentFetches(t *testing.T) {
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithCache(NewMemoryCache(), time.Minute), WithBudget("s", 1000, time.Hour))

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, _ = m.Fetch(context.Background(), fmt.Sprintf("q%d", i%5))
		}(i)
	}
	wg.Wait()
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
