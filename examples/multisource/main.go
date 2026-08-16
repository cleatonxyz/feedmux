// Command multisource shows priority merge, partial failure, caching and the
// rate budget, all against local test servers so it runs offline.
//
//	go run ./examples/multisource
package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/cleatonxyz/feedmux"
)

func main() {
	// Primary knows about pool-a. Backup knows about both, but disagrees on
	// pool-a; primary wins because it is registered first.
	primary := jsonServer(`[{"pool":"pool-a","tvl":1000000}]`)
	defer primary.Close()
	backup := jsonServer(`[{"pool":"pool-a","tvl":42},{"pool":"pool-b","tvl":400000}]`)
	defer backup.Close()
	// A third source is simply broken.
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer broken.Close()

	mk := func(name, url string) *feedmux.JSONSource {
		return &feedmux.JSONSource{
			SourceName: name,
			URL:        func(q string) string { return url + "?chain=" + q },
			Map: func(payload []byte) ([]feedmux.Record, error) {
				recs, skipped, err := feedmux.MapJSONPath(payload, "pool", "tvl")
				if skipped > 0 {
					fmt.Printf("  (%s skipped %d malformed rows)\n", name, skipped)
				}
				return recs, err
			},
			Fetcher: &feedmux.Fetcher{MaxRetries: 1, BaseDelay: 5 * time.Millisecond},
		}
	}

	cache := feedmux.NewMemoryCache()
	m := feedmux.New(
		[]feedmux.Source{mk("primary", primary.URL), mk("backup", backup.URL), mk("broken", broken.URL)},
		feedmux.WithCache(cache, time.Minute),
		feedmux.WithBudget("primary", 1, time.Hour), // deliberately tiny
	)

	ctx := context.Background()
	recs, srcErrs, err := m.Fetch(ctx, "base")
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("records:")
	for _, r := range recs {
		fmt.Printf("  %-8s %12.0f  source=%-8s cached=%-5v hash=%s\n",
			r.Key, r.Value, r.Source, r.Cached, r.ResponseHash[:8])
	}
	fmt.Println("\nsource errors (the call still succeeded):")
	for _, e := range srcErrs {
		fmt.Println("  -", e)
	}

	// Second call for the same query: served from cache, no budget spent.
	fmt.Printf("\nbudget left for primary before second call: %d\n", m.Remaining("primary"))
	recs2, _, err := m.Fetch(ctx, "base")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("second call cached=%v, budget left: %d\n", recs2[0].Cached, m.Remaining("primary"))

	// A different query cannot use the cache, and primary's budget is gone.
	_, srcErrs3, err := m.Fetch(ctx, "arbitrum")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("\nnew query, primary budget exhausted:")
	for _, e := range srcErrs3 {
		fmt.Println("  -", e)
	}
}

func jsonServer(body string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, body)
	}))
}
