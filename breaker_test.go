package feedmux

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBreakerOpensAfterThreshold(t *testing.T) {
	b := NewBreaker(3, time.Minute)
	now := time.Now()
	b.now = func() time.Time { return now }

	for i := 0; i < 2; i++ {
		if !b.Allow() {
			t.Fatalf("call %d should be allowed", i)
		}
		b.Failure()
	}
	if b.State() != Closed {
		t.Fatalf("state = %s, want closed below the threshold", b.State())
	}
	if !b.Allow() {
		t.Fatal("the threshold call should still be allowed")
	}
	b.Failure()
	if b.State() != Open {
		t.Fatalf("state = %s, want open", b.State())
	}
	if b.Allow() {
		t.Fatal("an open circuit must refuse calls")
	}
	if b.Failures() != 3 {
		t.Fatalf("Failures = %d, want 3", b.Failures())
	}
}

func TestBreakerRecoversThroughHalfOpen(t *testing.T) {
	b := NewBreaker(2, time.Minute)
	now := time.Now()
	b.now = func() time.Time { return now }

	b.Allow()
	b.Failure()
	b.Allow()
	b.Failure()
	if b.State() != Open {
		t.Fatal("should be open")
	}

	now = now.Add(2 * time.Minute)
	if !b.Allow() {
		t.Fatal("after the cooldown a trial must be allowed")
	}
	// Only one trial at a time, or half-open is a smaller herd.
	if b.Allow() {
		t.Fatal("a second concurrent trial must be refused")
	}
	b.Success()
	if b.State() != Closed {
		t.Fatalf("state = %s, want closed after a successful trial", b.State())
	}
	if b.Failures() != 0 {
		t.Fatalf("Failures = %d, want 0 after recovery", b.Failures())
	}
}

func TestFailedTrialReopensAndRestartsCooldown(t *testing.T) {
	b := NewBreaker(1, time.Minute)
	now := time.Now()
	b.now = func() time.Time { return now }

	b.Allow()
	b.Failure()
	now = now.Add(2 * time.Minute)
	if !b.Allow() {
		t.Fatal("trial should be allowed")
	}
	b.Failure() // the trial fails

	if b.State() != Open {
		t.Fatalf("state = %s, want open after a failed trial", b.State())
	}
	// The cooldown restarts from the failed trial, not from the original open.
	if b.Allow() {
		t.Fatal("cooldown should have restarted")
	}
	now = now.Add(2 * time.Minute)
	if !b.Allow() {
		t.Fatal("a new trial should be allowed after the restarted cooldown")
	}
}

func TestBreakerReset(t *testing.T) {
	b := NewBreaker(1, time.Hour)
	b.Allow()
	b.Failure()
	if b.State() != Open {
		t.Fatal("should be open")
	}
	b.Reset()
	if b.State() != Closed || b.Failures() != 0 {
		t.Fatalf("after Reset: state=%s failures=%d", b.State(), b.Failures())
	}
	if !b.Allow() {
		t.Fatal("a reset breaker must allow calls")
	}
}

func TestMuxStopsCallingABrokenSource(t *testing.T) {
	failing := &stubSource{name: "bad", err: errors.New("down")}
	good := &stubSource{name: "good", recs: []Record{{Key: "a", Value: 1}}}

	m := New([]Source{good, failing}, WithBreaker("bad", 2, time.Hour))

	for i := 0; i < 5; i++ {
		if _, _, err := m.Fetch(context.Background(), fmt.Sprintf("q%d", i)); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	// Two failures open the circuit; the remaining three never reach it.
	if got := failing.calls.Load(); got != 2 {
		t.Fatalf("broken source was called %d times, want 2", got)
	}
	if st := m.BreakerState("bad"); st != Open {
		t.Fatalf("BreakerState = %s, want open", st)
	}
	if st := m.BreakerState("good"); st != Closed {
		t.Fatalf("a healthy source should be closed, got %s", st)
	}

	_, errs, err := m.Fetch(context.Background(), "q9")
	if err != nil {
		t.Fatalf("the healthy source should still answer: %v", err)
	}
	found := false
	for _, e := range errs {
		if errors.Is(e, ErrCircuitOpen) {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected ErrCircuitOpen among %v", errs)
	}
}

func TestBudgetExhaustionDoesNotOpenTheCircuit(t *testing.T) {
	// Running out of quota is our own doing, not the provider failing. Counting
	// it would open the circuit on a perfectly healthy source.
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithBudget("s", 1, time.Hour), WithBreaker("s", 2, time.Hour))

	for i := 0; i < 4; i++ {
		_, _, _ = m.Fetch(context.Background(), fmt.Sprintf("q%d", i))
	}
	if st := m.BreakerState("s"); st != Closed {
		t.Fatalf("BreakerState = %s, want closed — budget exhaustion is not a provider failure", st)
	}
}

func TestSingleflightCollapsesConcurrentFetches(t *testing.T) {
	// The thundering-herd case: many goroutines want the same uncached query.
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}, delay: 40 * time.Millisecond}
	m := New([]Source{src})

	var wg sync.WaitGroup
	for i := 0; i < 25; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := m.Fetch(context.Background(), "same"); err != nil {
				t.Errorf("Fetch: %v", err)
			}
		}()
	}
	wg.Wait()

	if got := src.calls.Load(); got != 1 {
		t.Fatalf("source called %d times for one query, want 1", got)
	}
}

func TestTokenBucketAllowsBurstThenThrottles(t *testing.T) {
	b := NewTokenBucket(3, 1) // 3 burst, 1 token per second
	now := time.Now()
	b.now = func() time.Time { return now }

	for i := 0; i < 3; i++ {
		if !b.Allow() {
			t.Fatalf("burst call %d should be allowed", i)
		}
	}
	if b.Allow() {
		t.Fatal("the bucket should be empty after the burst")
	}
	if d := b.Delay(); d <= 0 || d > 2*time.Second {
		t.Fatalf("Delay = %s, want about a second", d)
	}

	now = now.Add(2 * time.Second)
	if !b.Allow() || !b.Allow() {
		t.Fatal("two tokens should have refilled")
	}
	if b.Allow() {
		t.Fatal("only two tokens should have refilled")
	}
}

func TestTokenBucketDoesNotOverfill(t *testing.T) {
	b := NewTokenBucket(2, 100)
	now := time.Now()
	b.now = func() time.Time { return now }
	b.Allow()
	b.Allow()

	now = now.Add(time.Hour)
	if got := b.Tokens(); got > 2 {
		t.Fatalf("Tokens = %v, must not exceed capacity 2", got)
	}
}

func TestNewTokenBucketPer(t *testing.T) {
	// 300 per hour with a burst of 10.
	b := NewTokenBucketPer(300, time.Hour, 10)
	if got := b.Tokens(); got != 10 {
		t.Fatalf("should start full: %v", got)
	}
	// 300/3600 = 0.0833 per second.
	now := time.Now()
	b.now = func() time.Time { return now }
	for i := 0; i < 10; i++ {
		b.Allow()
	}
	now = now.Add(12 * time.Second)
	if !b.Allow() {
		t.Fatal("a token should refill after ~12s")
	}
}

func TestTokenBucketNeverRefills(t *testing.T) {
	b := NewTokenBucket(1, 0)
	b.Allow()
	if d := b.Delay(); d < time.Hour {
		t.Fatalf("a bucket that never refills should report a very long wait, got %s", d)
	}
}

func TestMuxTokenBucketThrottles(t *testing.T) {
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithTokenBucket("s", 2, 0.0001))

	for i := 0; i < 4; i++ {
		_, _, _ = m.Fetch(context.Background(), fmt.Sprintf("q%d", i))
	}
	if got := src.calls.Load(); got != 2 {
		t.Fatalf("source called %d times, burst was 2", got)
	}
	if tk := m.BucketTokens("s"); tk >= 1 {
		t.Fatalf("BucketTokens = %v, expected the bucket to be drained", tk)
	}
	if tk := m.BucketTokens("unbudgeted"); tk != -1 {
		t.Fatalf("BucketTokens for an unconfigured source = %v, want -1", tk)
	}
}

func TestFileCacheSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	c1, err := NewFileCache(dir)
	if err != nil {
		t.Fatalf("NewFileCache: %v", err)
	}
	recs := []Record{{Key: "a", Value: 1, Source: "s", ResponseHash: "abc"}}
	c1.Set("k", recs, time.Hour)

	// A "restart": a brand new cache over the same directory.
	c2, err := NewFileCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := c2.Get("k")
	if !ok {
		t.Fatal("entry did not survive the restart")
	}
	if len(got) != 1 || got[0].ResponseHash != "abc" {
		t.Fatalf("provenance lost across restart: %+v", got)
	}
}

func TestFileCacheExpiryAndPurge(t *testing.T) {
	dir := t.TempDir()
	c, err := NewFileCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	c.now = func() time.Time { return now }

	c.Set("live", []Record{{Key: "a"}}, time.Hour)
	c.Set("dead", []Record{{Key: "b"}}, time.Minute)

	now = now.Add(30 * time.Minute)
	if _, ok := c.Get("live"); !ok {
		t.Fatal("live entry should still be served")
	}
	if _, ok := c.Get("dead"); ok {
		t.Fatal("expired entry must not be served")
	}
	if c.Len() != 2 {
		t.Fatalf("Len = %d, want 2 before purge", c.Len())
	}
	dropped, err := c.Purge()
	if err != nil {
		t.Fatalf("Purge: %v", err)
	}
	if dropped != 1 {
		t.Fatalf("dropped %d, want 1", dropped)
	}
	if c.Len() != 1 {
		t.Fatalf("Len = %d after purge, want 1", c.Len())
	}
}

func TestFileCacheTreatsCorruptionAsAMiss(t *testing.T) {
	// The cache is an optimization. Failing a fetch because a cache file was
	// truncated would turn a recoverable situation into an outage.
	dir := t.TempDir()
	c, err := NewFileCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	c.Set("k", []Record{{Key: "a"}}, time.Hour)

	path := c.path("k")
	if err := writeFile(path, "{not json"); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Get("k"); ok {
		t.Fatal("a corrupt entry must read as a miss")
	}
	dropped, err := c.Purge()
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 1 {
		t.Fatalf("Purge should remove the unusable entry, dropped %d", dropped)
	}
}

func TestFileCacheWithMux(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cache")
	fc, err := NewFileCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src}, WithCache(fc, time.Hour))

	for i := 0; i < 3; i++ {
		if _, _, err := m.Fetch(context.Background(), "q"); err != nil {
			t.Fatal(err)
		}
	}
	if got := src.calls.Load(); got != 1 {
		t.Fatalf("source called %d times, want 1 — the disk cache did not hold", got)
	}
}

func TestConcurrentBreakerAndBucket(t *testing.T) {
	src := &stubSource{name: "s", recs: []Record{{Key: "a", Value: 1}}}
	m := New([]Source{src},
		WithBreaker("s", 3, time.Second),
		WithTokenBucket("s", 100, 100),
		WithCache(NewMemoryCache(), time.Millisecond))

	var wg sync.WaitGroup
	var errCount atomic.Int64
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, _, err := m.Fetch(context.Background(), fmt.Sprintf("q%d", i%7)); err != nil {
				errCount.Add(1)
			}
			_ = m.BreakerState("s")
			_ = m.BucketTokens("s")
		}(i)
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("%d fetches failed unexpectedly", errCount.Load())
	}
}

func writeFile(path, content string) error {
	return os.WriteFile(path, []byte(content), 0o644)
}
