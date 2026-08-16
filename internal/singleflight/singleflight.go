// Package singleflight collapses concurrent identical calls into one.
//
// It is internal because it is a mechanism, not a promise: callers should see
// "the provider was called once", not a deduplication API they can configure.
//
// The problem it solves shows up the moment a cache expires. Twenty goroutines
// find the entry gone, twenty requests leave for the same URL, and the provider
// gets a burst it did not need to see — the thundering herd. Collapsing them
// means one request goes out and nineteen wait for its answer.
package singleflight

import "sync"

// Group runs one call per key at a time.
type Group[T any] struct {
	mu    sync.Mutex
	calls map[string]*call[T]
}

type call[T any] struct {
	wg     sync.WaitGroup
	val    T
	err    error
	shared bool
}

// Do runs fn for key, or waits for an in-flight call with the same key and
// returns its result.
//
// The bool reports whether the result was shared rather than freshly computed,
// which callers use to keep metrics honest: ten shared results are one upstream
// call, not ten.
func (g *Group[T]) Do(key string, fn func() (T, error)) (T, error, bool) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*call[T])
	}
	if c, ok := g.calls[key]; ok {
		c.shared = true
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := new(call[T])
	c.wg.Add(1)
	g.calls[key] = c
	g.mu.Unlock()

	// Errors are shared too. Ten callers all failing against a dead provider is
	// the correct outcome — retrying nine more times immediately would be the
	// herd all over again, just slower.
	c.val, c.err = fn()
	c.wg.Done()

	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()

	return c.val, c.err, false
}

// InFlight reports how many distinct calls are running.
func (g *Group[T]) InFlight() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.calls)
}
