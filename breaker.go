package feedmux

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrCircuitOpen means the source is being skipped because it has been failing.
var ErrCircuitOpen = errors.New("feedmux: circuit open")

// BreakerState is where a circuit currently sits.
type BreakerState int

const (
	// Closed is normal operation: requests go through.
	Closed BreakerState = iota
	// Open means requests are refused without being attempted.
	Open
	// HalfOpen means one trial request is allowed to test recovery.
	HalfOpen
)

func (s BreakerState) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

// Breaker stops calling a source that is clearly down.
//
// Retries help with a blip and hurt during an outage: every retry adds load to
// something already struggling, and the caller waits through timeouts for an
// answer that is not coming. After enough consecutive failures the breaker
// opens and fails fast, then lets a single trial request through once the
// cooldown passes.
//
// The half-open state exists so recovery does not arrive as another herd. One
// request tests the water; the rest wait for its verdict.
type Breaker struct {
	// Threshold is the number of consecutive failures that opens the circuit.
	// Zero means 5.
	Threshold int
	// Cooldown is how long the circuit stays open before a trial. Zero means 30s.
	Cooldown time.Duration

	mu          sync.Mutex
	failures    int
	state       BreakerState
	openedAt    time.Time
	trialActive bool
	now         func() time.Time // overridable in tests
}

// NewBreaker returns a breaker with the given threshold and cooldown.
func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{Threshold: threshold, Cooldown: cooldown}
}

func (b *Breaker) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *Breaker) threshold() int {
	if b.Threshold <= 0 {
		return 5
	}
	return b.Threshold
}

func (b *Breaker) cooldown() time.Duration {
	if b.Cooldown <= 0 {
		return 30 * time.Second
	}
	return b.Cooldown
}

// Allow reports whether a request may proceed, and moves the circuit to
// half-open when the cooldown has passed.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case Closed:
		return true
	case Open:
		if b.clock().Sub(b.openedAt) < b.cooldown() {
			return false
		}
		b.state = HalfOpen
		b.trialActive = true
		return true
	default: // HalfOpen
		// Exactly one trial at a time. Letting several through would make the
		// half-open state a smaller version of the herd it exists to prevent.
		if b.trialActive {
			return false
		}
		b.trialActive = true
		return true
	}
}

// Success records a successful call, closing the circuit.
func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.state = Closed
	b.trialActive = false
}

// Failure records a failed call, opening the circuit at the threshold.
func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.failures++
	b.trialActive = false
	if b.state == HalfOpen {
		// The trial failed: straight back to open, and the cooldown restarts.
		// Counting it as one more failure toward a threshold would let a source
		// that recovers and breaks repeatedly stay half-open forever.
		b.state = Open
		b.openedAt = b.clock()
		return
	}
	if b.failures >= b.threshold() {
		b.state = Open
		b.openedAt = b.clock()
	}
}

// State returns the current state, advancing to half-open if the cooldown has
// elapsed.
func (b *Breaker) State() BreakerState {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && b.clock().Sub(b.openedAt) >= b.cooldown() {
		return HalfOpen
	}
	return b.state
}

// Failures is the current consecutive failure count.
func (b *Breaker) Failures() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.failures
}

// Reset returns the breaker to its initial state.
func (b *Breaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures, b.state, b.trialActive = 0, Closed, false
}

// WithBreaker gives a named source its own circuit breaker.
func WithBreaker(source string, threshold int, cooldown time.Duration) Option {
	return func(m *Mux) {
		if m.breakers == nil {
			m.breakers = make(map[string]*Breaker)
		}
		m.breakers[source] = NewBreaker(threshold, cooldown)
	}
}

// BreakerState returns a source's circuit state, or Closed when it has no
// breaker configured.
func (m *Mux) BreakerState(source string) BreakerState {
	m.mu.Lock()
	b := m.breakers[source]
	m.mu.Unlock()
	if b == nil {
		return Closed
	}
	return b.State()
}

func (m *Mux) breakerFor(name string) *Breaker {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.breakers[name]
}

func openCircuitError(source string, b *Breaker) error {
	return fmt.Errorf("%w: source %s has failed %d times", ErrCircuitOpen, source, b.Failures())
}
