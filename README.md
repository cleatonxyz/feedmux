# feedmux

Fetch from several data sources behind one interface — under a rate budget,
with retries, a cache, and provenance on every record. Go, no dependencies.

> **Status: v0.** The API can still change.

## Why

Ingestion code that starts as "just fetch this endpoint" reliably grows the same
four things: retries with backoff, a cache, a per-provider rate limit, and an
answer to *where did this number come from*. This is those four, written once.

Nothing here knows about any specific API. You plug in sources; the package
supplies the plumbing they share.

## Install

```bash
go get github.com/cleatonxyz/feedmux
```

## Use

```go
llama := &feedmux.JSONSource{
    SourceName: "defillama",
    URL:        func(chain string) string { return "https://api.llama.fi/pools/" + chain },
    Map: func(payload []byte) ([]feedmux.Record, error) {
        recs, skipped, err := feedmux.MapJSONPath(payload, "pool", "tvlUsd")
        if skipped > 0 {
            log.Printf("defillama: skipped %d malformed rows", skipped)
        }
        return recs, err
    },
}

m := feedmux.New(
    []feedmux.Source{llama, backup},           // priority = registration order
    feedmux.WithCache(feedmux.NewMemoryCache(), 5*time.Minute),
    feedmux.WithBudget("defillama", 300, time.Hour),
)

recs, srcErrs, err := m.Fetch(ctx, "base")
```

Every record comes back with `Source`, `FetchedAt`, `ObservedAt`,
`ResponseHash`, and whether it was `Cached`.

Runnable version: `go run ./examples/multisource` (uses a local test server, no
network needed).

## Resilience

```go
m := feedmux.New(sources,
    feedmux.WithBreaker("defillama", 5, 30*time.Second),   // stop calling a dead source
    feedmux.WithTokenBucket("defillama", 10, 0.083),       // shape the traffic
    feedmux.WithBudget("defillama", 300, time.Hour),       // stay inside the quota
)

m.BreakerState("defillama")   // closed | open | half-open
m.BucketTokens("defillama")   // remaining burst
```

**Circuit breaker.** Retries help with a blip and hurt during an outage: each
one adds load to something already struggling while the caller waits through
timeouts for an answer that is not coming. After N consecutive failures the
circuit opens and fails fast, then lets exactly *one* trial request through
after the cooldown — recovery should not arrive as another herd either.

Budget exhaustion never opens the circuit. Running out of quota is our own
doing, not the provider failing, and counting it would take down a healthy
source.

**Token bucket alongside the fixed window.** The two answer different questions.
A fixed window matches how providers publish limits ("300/hour"), which keeps
you inside the quota. A bucket controls the *shape* of traffic, which keeps you
from being throttled — a fixed window happily lets all 300 leave in the first
second.

**Request collapsing.** Concurrent identical queries become one upstream call.
Without it, a cache expiring under load sends one request per waiting
goroutine, aimed at a provider that is already rate limiting you.

## Disk cache

```go
fc, _ := feedmux.NewFileCache("/var/cache/feedmux")
m := feedmux.New(sources, feedmux.WithCache(fc, 5*time.Minute))
```

Survives a restart, so a redeploy does not start cold and spend quota
re-fetching what it already had. One JSON file per key, no index and no
background thread — inspectable with `ls` and `cat`, which for an ingestion
cache is worth more than throughput. Writes go through a temp file and a rename,
so a crash mid-write leaves the previous entry intact. A corrupt entry reads as
a miss rather than an error: the cache is an optimization, and failing a fetch
because a cache file was truncated turns a recoverable situation into an outage.

## Decisions worth knowing

**A failing source does not fail the call.** Partial data with known provenance
beats no data. The per-source errors come back alongside the records so the
caller decides; only when *every* source fails do you get `ErrAllFailed`.

**Merge precedence is registration order, and it is deterministic.** Sources are
fetched concurrently, but results are reordered before merging — a slow primary
still beats a fast backup. Override with `Merge` for last-write-wins,
highest-value, or anything else.

**Budgets are per source, not global.** A free tier and a paid tier have
different limits; one shared counter would either waste the generous one or blow
through the strict one. `Remaining(name)` tells you where you stand.

**Permanent failures are not retried.** 429 and 5xx get another attempt; a 400
or 404 will fail identically forever, and retrying it just burns budget.
`Retry-After` beats the local backoff formula, since the provider knows better.

**Backoff uses full jitter.** Without it, every client that failed together
retries together and the retry storm reproduces the outage. The delay is uniform
in `[0, exponential)`, which spreads a synchronized herd far better than the
common "half the delay plus a bit".

**Malformed rows are skipped *and counted*.** One bad row in a thousand should
not fail the batch, but dropping it silently is worse — so `MapJSONPath` returns
the count.

**The cache returns copies and never sweeps itself.** Handing out the stored
slice lets one caller's mutation corrupt the next caller's read. And a
background goroutine started by a library is a goroutine you cannot see or stop,
so call `Purge()` on your own schedule.

## Roadmap

- Redis cache backend
- JSON-RPC source helper for chain reads
- per-source metrics hooks (Prometheus-shaped, without the dependency)

## License

MIT
