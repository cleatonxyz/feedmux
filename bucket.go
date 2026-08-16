package feedmux

import (
	"sync"
	"time"
)

// TokenBucket is a rate limiter that allows a burst and then refills steadily.
//
// It sits alongside the fixed-window budget rather than replacing it, because
// the two answer different questions. A fixed window matches how providers
// publish limits ("300 requests per hour"), which is what you need to stay
// within a quota. A token bucket controls the *shape* of traffic, which is what
// you need to avoid being throttled — a fixed window happily lets all 300
// requests leave in the first second, and many providers will refuse them.
//
// A TokenBucket is safe for concurrent use.
type TokenBucket struct {
	mu       sync.Mutex
	capacity float64
	tokens   float64
	// refill is tokens added per second.
	refill float64
	last   time.Time
	now    func() time.Time // overridable in tests
}

// NewTokenBucket returns a bucket holding capacity tokens, refilled at rate per
// second, starting full.
//
// Starting full is deliberate: a process that has just booted has not used any
// quota, and making it wait for its first request would be pure ceremony.
func NewTokenBucket(capacity int, perSecond float64) *TokenBucket {
	return &TokenBucket{
		capacity: float64(capacity),
		tokens:   float64(capacity),
		refill:   perSecond,
	}
}

// NewTokenBucketPer builds a bucket from a provider's published limit: n
// requests per window, with the burst capped at burst.
func NewTokenBucketPer(n int, window time.Duration, burst int) *TokenBucket {
	if window <= 0 {
		window = time.Second
	}
	return NewTokenBucket(burst, float64(n)/window.Seconds())
}

func (b *TokenBucket) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

// Allow takes one token if available.
func (b *TokenBucket) Allow() bool { return b.AllowN(1) }

// AllowN takes n tokens if available.
func (b *TokenBucket) AllowN(n int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	if b.tokens < float64(n) {
		return false
	}
	b.tokens -= float64(n)
	return true
}

// Tokens is the number currently available.
func (b *TokenBucket) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	return b.tokens
}

// Wait blocks until a token is available or ctx-like deadline passes, whichever
// comes first, and reports whether it got one.
//
// Delay returns the wait rather than sleeping, so a caller can decide between
// waiting, failing fast, or trying another source — a decision a library should
// not make on the caller's behalf.
func (b *TokenBucket) Delay() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance()
	if b.tokens >= 1 {
		return 0
	}
	if b.refill <= 0 {
		// A bucket that never refills will never allow another request; saying
		// "forever" is more useful than a plausible-looking small number.
		return time.Duration(1<<62 - 1)
	}
	needed := 1 - b.tokens
	return time.Duration(needed / b.refill * float64(time.Second))
}

func (b *TokenBucket) advance() {
	now := b.clock()
	if b.last.IsZero() {
		b.last = now
		return
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed <= 0 {
		return
	}
	b.last = now
	b.tokens += elapsed * b.refill
	if b.tokens > b.capacity {
		b.tokens = b.capacity
	}
}

// WithTokenBucket gives a named source a token bucket in addition to any
// fixed-window budget.
func WithTokenBucket(source string, capacity int, perSecond float64) Option {
	return func(m *Mux) {
		if m.buckets == nil {
			m.buckets = make(map[string]*TokenBucket)
		}
		m.buckets[source] = NewTokenBucket(capacity, perSecond)
	}
}

func (m *Mux) bucketFor(name string) *TokenBucket {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.buckets[name]
}

// BucketTokens reports a source's remaining burst allowance, or -1 when it has
// no token bucket.
func (m *Mux) BucketTokens(source string) float64 {
	b := m.bucketFor(source)
	if b == nil {
		return -1
	}
	return b.Tokens()
}
