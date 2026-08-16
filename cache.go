package feedmux

import (
	"sync"
	"time"
)

// Cache stores fetched records for a while. Implementations must be safe for
// concurrent use.
type Cache interface {
	Get(key string) ([]Record, bool)
	Set(key string, recs []Record, ttl time.Duration)
}

// MemoryCache is an in-process TTL cache.
type MemoryCache struct {
	mu    sync.RWMutex
	items map[string]cacheItem
	now   func() time.Time // overridable in tests
}

type cacheItem struct {
	recs      []Record
	expiresAt time.Time
}

// NewMemoryCache returns an empty cache.
func NewMemoryCache() *MemoryCache {
	return &MemoryCache{items: make(map[string]cacheItem), now: time.Now}
}

// Get returns a copy of the cached records.
//
// A copy, not the slice itself: handing out the stored slice lets one caller's
// mutation — setting Cached, rewriting a field — silently corrupt what the next
// caller sees.
func (c *MemoryCache) Get(key string) ([]Record, bool) {
	c.mu.RLock()
	it, ok := c.items[key]
	c.mu.RUnlock()
	if !ok || c.now().After(it.expiresAt) {
		return nil, false
	}
	out := make([]Record, len(it.recs))
	copy(out, it.recs)
	return out, true
}

// Set stores records under key for ttl.
func (c *MemoryCache) Set(key string, recs []Record, ttl time.Duration) {
	stored := make([]Record, len(recs))
	copy(stored, recs)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[key] = cacheItem{recs: stored, expiresAt: c.now().Add(ttl)}
}

// Len returns the number of entries, expired ones included.
func (c *MemoryCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.items)
}

// Purge drops expired entries. Nothing calls it automatically: a background
// goroutine started by a library is a goroutine the caller cannot see or stop.
func (c *MemoryCache) Purge() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	dropped := 0
	for k, it := range c.items {
		if now.After(it.expiresAt) {
			delete(c.items, k)
			dropped++
		}
	}
	return dropped
}
