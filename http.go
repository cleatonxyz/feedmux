package feedmux

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// ErrHTTP is returned for a non-2xx response.
type ErrHTTP struct {
	Status int
	Body   string
}

func (e *ErrHTTP) Error() string {
	return fmt.Sprintf("feedmux: http %d: %s", e.Status, truncate(e.Body, 200))
}

// Retryable reports whether retrying could plausibly succeed. 429 and 5xx are
// worth another attempt; a 400 or 404 will fail identically forever, and
// retrying it just burns budget.
func (e *ErrHTTP) Retryable() bool {
	return e.Status == http.StatusTooManyRequests || e.Status >= 500
}

// Fetcher performs HTTP requests with retry, backoff and payload hashing.
//
// The zero value is usable: it retries 3 times against http.DefaultClient.
type Fetcher struct {
	Client *http.Client
	// MaxRetries counts attempts after the first. Zero means 3.
	MaxRetries int
	// BaseDelay is the first backoff step. Zero means 250ms.
	BaseDelay time.Duration
	// MaxDelay caps the backoff. Zero means 10s.
	MaxDelay time.Duration
	// UserAgent identifies this client to the provider. Sending a real one is
	// the difference between being rate limited and being blocked.
	UserAgent string

	rngMu sync.Mutex
	rng   *rand.Rand
}

// Response is a fetched payload with its hash.
type Response struct {
	Body []byte
	// Hash identifies the exact bytes, for provenance.
	Hash string
	// FetchedAt is when the successful response arrived.
	FetchedAt time.Time
	// Attempts is how many requests were made, including the successful one.
	Attempts int
}

// Get fetches url, retrying transient failures with exponential backoff and
// full jitter.
//
// Jitter matters more than it looks: without it, every client that failed
// together retries together, and the retry storm reproduces the outage that
// caused it. Retry-After is honoured when the server sends it, because the
// provider knows better than the backoff formula.
func (f *Fetcher) Get(ctx context.Context, url string) (*Response, error) {
	client := f.Client
	if client == nil {
		client = http.DefaultClient
	}
	maxRetries := f.MaxRetries
	if maxRetries == 0 {
		maxRetries = 3
	}
	base := f.BaseDelay
	if base == 0 {
		base = 250 * time.Millisecond
	}
	maxDelay := f.MaxDelay
	if maxDelay == 0 {
		maxDelay = 10 * time.Second
	}

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			delay := f.backoff(base, maxDelay, attempt, lastErr)
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("feedmux: %w (last error: %v)", ctx.Err(), lastErr)
			case <-time.After(delay):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, fmt.Errorf("feedmux: build request: %w", err)
		}
		if f.UserAgent != "" {
			req.Header.Set("User-Agent", f.UserAgent)
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			if ctx.Err() != nil {
				return nil, fmt.Errorf("feedmux: %w", ctx.Err())
			}
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			httpErr := &ErrHTTP{Status: resp.StatusCode, Body: string(body)}
			if ra := resp.Header.Get("Retry-After"); ra != "" {
				httpErr.Body = "retry-after=" + ra + " " + httpErr.Body
			}
			lastErr = httpErr
			if !httpErr.Retryable() {
				return nil, httpErr // no point spending budget on a permanent failure
			}
			continue
		}

		sum := sha256.Sum256(body)
		return &Response{
			Body:      body,
			Hash:      hex.EncodeToString(sum[:]),
			FetchedAt: time.Now().UTC(),
			Attempts:  attempt + 1,
		}, nil
	}
	return nil, fmt.Errorf("feedmux: giving up after %d attempts: %w", maxRetries+1, lastErr)
}

func (f *Fetcher) backoff(base, max time.Duration, attempt int, lastErr error) time.Duration {
	// The server's own Retry-After beats any local guess.
	var httpErr *ErrHTTP
	if errors.As(lastErr, &httpErr) {
		if d, ok := parseRetryAfter(httpErr.Body); ok {
			if d > max {
				return max
			}
			return d
		}
	}
	exp := float64(base) * math.Pow(2, float64(attempt-1))
	if exp > float64(max) {
		exp = float64(max)
	}
	// Full jitter: uniform in [0, exp), which spreads a synchronized herd far
	// better than the more common "exp/2 plus a bit".
	f.rngMu.Lock()
	if f.rng == nil {
		f.rng = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	d := time.Duration(f.rng.Int63n(int64(exp) + 1))
	f.rngMu.Unlock()
	return d
}

func parseRetryAfter(body string) (time.Duration, bool) {
	const prefix = "retry-after="
	if len(body) < len(prefix) || body[:len(prefix)] != prefix {
		return 0, false
	}
	rest := body[len(prefix):]
	end := 0
	for end < len(rest) && rest[end] != ' ' {
		end++
	}
	secs, err := strconv.Atoi(rest[:end])
	if err != nil || secs < 0 {
		return 0, false
	}
	return time.Duration(secs) * time.Second, true
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
