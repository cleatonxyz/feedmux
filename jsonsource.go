package feedmux

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// JSONSource is a Source that fetches JSON over HTTP and maps it to records.
//
// Every provider shapes its JSON differently, so the mapping stays the caller's
// job. What is shared — the request, retries, the payload hash, stamping
// provenance onto each record — lives here.
type JSONSource struct {
	// SourceName appears in Record.Source and in budget accounting.
	SourceName string
	// URL builds the request URL for a query.
	URL func(query string) string
	// Map turns a decoded payload into records. Source, FetchedAt and
	// ResponseHash are filled in afterwards, so Map can leave them zero.
	Map func(payload []byte) ([]Record, error)
	// Fetcher performs the request. Zero value is fine.
	Fetcher *Fetcher
}

// Name implements Source.
func (s *JSONSource) Name() string { return s.SourceName }

// Fetch implements Source.
func (s *JSONSource) Fetch(ctx context.Context, query string) ([]Record, error) {
	if s.URL == nil || s.Map == nil {
		return nil, fmt.Errorf("feedmux: source %q needs both URL and Map", s.SourceName)
	}
	f := s.Fetcher
	if f == nil {
		f = &Fetcher{}
	}
	resp, err := f.Get(ctx, s.URL(query))
	if err != nil {
		return nil, err
	}
	recs, err := s.Map(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("feedmux: source %q: map payload: %w", s.SourceName, err)
	}
	for i := range recs {
		recs[i].Source = s.SourceName
		recs[i].ResponseHash = resp.Hash
		recs[i].FetchedAt = resp.FetchedAt
		if recs[i].ObservedAt.IsZero() {
			// No timestamp from the provider: the honest fallback is when we
			// fetched it, not now, and never a guess at when it was true.
			recs[i].ObservedAt = resp.FetchedAt
		}
	}
	return recs, nil
}

// MapJSONPath is a small helper for the common shape: a top-level array of
// objects, one record per element.
//
// keyField and valueField name the JSON fields to read. A record whose value
// field is missing or non-numeric is skipped and counted, because one malformed
// row in a thousand should not fail the batch — but silently dropping it would
// be worse, so the count comes back.
func MapJSONPath(payload []byte, keyField, valueField string) (recs []Record, skipped int, err error) {
	var rows []map[string]any
	if err := json.Unmarshal(payload, &rows); err != nil {
		return nil, 0, fmt.Errorf("decode array: %w", err)
	}
	for _, row := range rows {
		k, ok := row[keyField].(string)
		if !ok || k == "" {
			skipped++
			continue
		}
		v, ok := numberOf(row[valueField])
		if !ok {
			skipped++
			continue
		}
		rec := Record{Key: k, Value: v}
		if ts, ok := row["timestamp"]; ok {
			if secs, ok := numberOf(ts); ok {
				rec.ObservedAt = time.Unix(int64(secs), 0).UTC()
			}
		}
		recs = append(recs, rec)
	}
	return recs, skipped, nil
}

func numberOf(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case string:
		// Some providers quote numbers. Accept it rather than lose the row.
		var f float64
		if _, err := fmt.Sscanf(strings.TrimSpace(x), "%g", &f); err == nil {
			return f, true
		}
	}
	return 0, false
}
