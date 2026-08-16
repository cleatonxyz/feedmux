package singleflight

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCollapsesConcurrentCalls(t *testing.T) {
	var g Group[int]
	var calls atomic.Int64
	release := make(chan struct{})

	const goroutines = 50
	var wg sync.WaitGroup
	results := make([]int, goroutines)
	shared := make([]bool, goroutines)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, err, sh := g.Do("same-key", func() (int, error) {
				calls.Add(1)
				<-release // hold the call open so the others pile up behind it
				return 42, nil
			})
			if err != nil {
				t.Errorf("Do: %v", err)
			}
			results[i], shared[i] = v, sh
		}(i)
	}

	// Give the goroutines time to queue, then let the single call finish.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("provider called %d times, want 1", got)
	}
	sharedCount := 0
	for i := range results {
		if results[i] != 42 {
			t.Fatalf("goroutine %d got %d, want 42", i, results[i])
		}
		if shared[i] {
			sharedCount++
		}
	}
	if sharedCount == 0 {
		t.Fatal("no caller was told its result was shared")
	}
	if sharedCount == goroutines {
		t.Fatal("the caller that did the work must not be marked shared")
	}
}

func TestErrorsAreShared(t *testing.T) {
	// Ten callers all failing against a dead provider is correct: retrying nine
	// more times immediately would be the herd again, just slower.
	var g Group[int]
	var calls atomic.Int64
	want := errors.New("provider down")
	release := make(chan struct{})

	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err, _ := g.Do("k", func() (int, error) {
				calls.Add(1)
				<-release
				return 0, want
			})
			errs[i] = err
		}(i)
	}
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("provider called %d times, want 1", got)
	}
	for i, err := range errs {
		if !errors.Is(err, want) {
			t.Fatalf("caller %d got %v, want the shared error", i, err)
		}
	}
}

func TestDifferentKeysDoNotCollapse(t *testing.T) {
	var g Group[string]
	var calls atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, _, _ = g.Do(string(rune('a'+i)), func() (string, error) {
				calls.Add(1)
				return "v", nil
			})
		}(i)
	}
	wg.Wait()
	if got := calls.Load(); got != 5 {
		t.Fatalf("distinct keys collapsed: %d calls, want 5", got)
	}
}

func TestKeyIsReusableAfterCompletion(t *testing.T) {
	// Collapsing is per in-flight call, not a cache: once a call finishes the
	// next one must actually run.
	var g Group[int]
	var calls atomic.Int64
	fn := func() (int, error) {
		calls.Add(1)
		return 1, nil
	}
	for i := 0; i < 3; i++ {
		if _, _, shared := g.Do("k", fn); shared {
			t.Fatalf("call %d was marked shared but nothing was in flight", i)
		}
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("got %d calls, want 3", got)
	}
	if g.InFlight() != 0 {
		t.Fatalf("InFlight = %d after completion", g.InFlight())
	}
}
