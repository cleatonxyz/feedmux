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

- pluggable cache backends (disk, Redis)
- token-bucket budget alongside the fixed window
- circuit breaker per source
- JSON-RPC source helper for chain reads

## License

MIT
