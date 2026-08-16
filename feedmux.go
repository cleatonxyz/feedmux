// Package feedmux fetches from several data sources behind one interface,
// under a rate budget, with every record carrying where it came from.
//
// It exists because ingestion code that starts as "just fetch this endpoint"
// reliably grows the same four things: retries, a cache, a rate limiter, and an
// answer to "where did this number come from". Those are worth writing once.
//
// Nothing here knows about any specific API. Sources are plugged in; the
// package supplies the plumbing they share.
package feedmux

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/cleatonxyz/feedmux/internal/singleflight"
)

var (
	// ErrNoSources means the mux was built without any source.
	ErrNoSources = errors.New("feedmux: no sources configured")
	// ErrAllFailed means every source returned an error.
	ErrAllFailed = errors.New("feedmux: all sources failed")
	// ErrBudgetExhausted means the rate budget for a source is spent.
	ErrBudgetExhausted = errors.New("feedmux: rate budget exhausted")
)

// Record is one datum with its provenance attached.
//
// Provenance travels with the value rather than in a side table, because the
// moment a number is disputed, the question is always "which source, when,
// from what response" — and by then the side table has usually been lost.
type Record struct {
	Key   string
	Value float64
	// ObservedAt is when the value was true according to the source.
	ObservedAt time.Time
	// FetchedAt is when this process received it.
	FetchedAt time.Time
	// Source is the name of the source that produced it.
	Source string
	// ResponseHash identifies the exact payload it was parsed from.
	ResponseHash string
	// Cached reports whether it came from the cache rather than the network.
	Cached bool
	// Extra carries source-specific fields.
	Extra map[string]string
}

// Source fetches records for a query. Implementations must be safe for
// concurrent use and must respect ctx.
type Source interface {
	// Name identifies the source in provenance and in budget accounting.
	Name() string
	// Fetch returns records for the query.
	Fetch(ctx context.Context, query string) ([]Record, error)
}

// Mux fans a query out across sources and merges the results.
type Mux struct {
	sources  []Source
	limits   map[string]*budget
	breakers map[string]*Breaker
	buckets  map[string]*TokenBucket
	cache    Cache
	ttl      time.Duration
	// flight collapses concurrent identical fetches into one upstream call.
	flight singleflight.Group[[]Record]
	// Merge decides which record wins when several sources answer for the same
	// key. Defaults to first-source-wins in registration order.
	Merge func(existing, candidate Record) Record
	mu    sync.Mutex
}

// Option configures a Mux.
type Option func(*Mux)

// WithCache stores fetched records for ttl, so a retry or a second consumer in
// the same window does not spend budget again.
func WithCache(c Cache, ttl time.Duration) Option {
	return func(m *Mux) { m.cache, m.ttl = c, ttl }
}

// WithBudget caps how many fetches a named source may make per window.
//
// The cap is per source rather than global on purpose: a free tier and a paid
// tier have different limits, and one shared counter would either waste the
// generous one or blow through the strict one.
func WithBudget(source string, calls int, window time.Duration) Option {
	return func(m *Mux) {
		if m.limits == nil {
			m.limits = make(map[string]*budget)
		}
		m.limits[source] = newBudget(calls, window)
	}
}

// New returns a Mux over the given sources, queried in registration order.
func New(sources []Source, opts ...Option) *Mux {
	m := &Mux{sources: sources}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Fetch queries every source concurrently and merges their records by key.
//
// A source that fails does not fail the call: partial data with known
// provenance beats no data, and the errors are returned alongside the records
// so a caller can decide. Only when every source fails is an error returned.
func (m *Mux) Fetch(ctx context.Context, query string) ([]Record, []error, error) {
	if len(m.sources) == 0 {
		return nil, nil, ErrNoSources
	}

	type result struct {
		rank int
		recs []Record
		err  error
	}
	out := make(chan result, len(m.sources))
	var wg sync.WaitGroup
	for i, src := range m.sources {
		wg.Add(1)
		go func(rank int, src Source) {
			defer wg.Done()
			recs, err := m.fetchOne(ctx, src, query)
			out <- result{rank, recs, err}
		}(i, src)
	}
	wg.Wait()
	close(out)

	results := make([]result, 0, len(m.sources))
	for r := range out {
		results = append(results, r)
	}
	// Restore registration order so merge precedence is deterministic even
	// though the fetches raced.
	sort.Slice(results, func(i, j int) bool { return results[i].rank < results[j].rank })

	merged := make(map[string]Record)
	var errs []error
	failures := 0
	for _, r := range results {
		if r.err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", m.sources[r.rank].Name(), r.err))
			failures++
			continue
		}
		for _, rec := range r.recs {
			existing, ok := merged[rec.Key]
			if !ok {
				merged[rec.Key] = rec
				continue
			}
			if m.Merge != nil {
				merged[rec.Key] = m.Merge(existing, rec)
			}
			// Default: keep the earlier source, which is the higher-priority one.
		}
	}
	if failures == len(m.sources) {
		return nil, errs, fmt.Errorf("%w: %d sources", ErrAllFailed, failures)
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	recs := make([]Record, 0, len(keys))
	for _, k := range keys {
		recs = append(recs, merged[k])
	}
	return recs, errs, nil
}

func (m *Mux) fetchOne(ctx context.Context, src Source, query string) ([]Record, error) {
	cacheKey := src.Name() + "\x00" + query
	if m.cache != nil {
		if recs, ok := m.cache.Get(cacheKey); ok {
			for i := range recs {
				recs[i].Cached = true
			}
			return recs, nil
		}
	}

	// The circuit is checked before the budget: a source that is down should
	// not spend quota discovering that again.
	breaker := m.breakerFor(src.Name())
	if breaker != nil && !breaker.Allow() {
		return nil, openCircuitError(src.Name(), breaker)
	}

	// Collapse concurrent identical fetches. Without this, a cache expiring
	// under load sends one request per waiting goroutine — the thundering herd,
	// aimed at a provider that is already rate limiting us.
	recs, err, shared := m.flight.Do(cacheKey, func() ([]Record, error) {
		if b := m.budgetFor(src.Name()); b != nil {
			if !b.take() {
				return nil, fmt.Errorf("%w: source %s", ErrBudgetExhausted, src.Name())
			}
		}
		if tb := m.bucketFor(src.Name()); tb != nil {
			if !tb.Allow() {
				return nil, fmt.Errorf("%w: source %s is over its burst rate, retry in %s",
					ErrBudgetExhausted, src.Name(), tb.Delay())
			}
		}
		out, err := src.Fetch(ctx, query)
		if err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		for i := range out {
			if out[i].Source == "" {
				out[i].Source = src.Name()
			}
			if out[i].FetchedAt.IsZero() {
				out[i].FetchedAt = now
			}
		}
		if m.cache != nil && m.ttl > 0 {
			m.cache.Set(cacheKey, out, m.ttl)
		}
		return out, nil
	})

	if breaker != nil {
		// A shared result reflects somebody else's call, so it must not move
		// this breaker a second time for the same upstream request.
		if !shared {
			if err != nil && !errors.Is(err, ErrBudgetExhausted) {
				// Budget exhaustion is our own doing, not the provider failing;
				// counting it would open the circuit on a healthy source.
				breaker.Failure()
			} else if err == nil {
				breaker.Success()
			}
		}
	}
	if err != nil {
		return nil, err
	}
	// Every caller after the first is reading a shared result, which is a cache
	// hit in all but name.
	if shared {
		out := make([]Record, len(recs))
		copy(out, recs)
		for i := range out {
			out[i].Cached = true
		}
		return out, nil
	}
	return recs, nil
}

func (m *Mux) budgetFor(name string) *budget {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.limits[name]
}

// Remaining reports how many calls a source may still make in the current
// window. It returns -1 when the source has no budget configured.
func (m *Mux) Remaining(source string) int {
	b := m.budgetFor(source)
	if b == nil {
		return -1
	}
	return b.remaining()
}

// budget is a fixed-window counter. A token bucket would smooth bursts better,
// but published API limits are almost always stated as "N requests per window",
// and matching the stated shape means the numbers here can be read straight off
// the provider's docs.
type budget struct {
	mu       sync.Mutex
	limit    int
	window   time.Duration
	used     int
	windowAt time.Time
	now      func() time.Time // overridable in tests
}

func newBudget(limit int, window time.Duration) *budget {
	return &budget{limit: limit, window: window, now: time.Now}
}

func (b *budget) take() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roll()
	if b.used >= b.limit {
		return false
	}
	b.used++
	return true
}

func (b *budget) remaining() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roll()
	return b.limit - b.used
}

func (b *budget) roll() {
	now := b.now()
	if b.windowAt.IsZero() || now.Sub(b.windowAt) >= b.window {
		b.windowAt, b.used = now, 0
	}
}
