package feedmux

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// FileCache stores records on disk, so a restart does not start from a cold
// cache and spend quota re-fetching what it already had.
//
// It is deliberately simple: one JSON file per key, named by a hash. No index,
// no compaction, no background thread. That makes it inspectable with `ls` and
// `cat` when something looks wrong, which for a cache in an ingestion pipeline
// is worth more than throughput.
type FileCache struct {
	dir string
	mu  sync.RWMutex
	now func() time.Time // overridable in tests
}

type fileEntry struct {
	ExpiresAt time.Time `json:"expires_at"`
	Records   []Record  `json:"records"`
}

// NewFileCache creates or opens a cache directory.
func NewFileCache(dir string) (*FileCache, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("feedmux: create cache dir: %w", err)
	}
	return &FileCache{dir: dir}, nil
}

func (c *FileCache) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *FileCache) path(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(c.dir, hex.EncodeToString(sum[:])+".json")
}

// Get returns cached records if the entry exists and has not expired.
//
// A corrupt or unreadable entry is treated as a miss rather than an error. The
// cache is an optimization; failing the fetch because a cache file was
// truncated would turn a recoverable situation into an outage.
func (c *FileCache) Get(key string) ([]Record, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	b, err := os.ReadFile(c.path(key))
	if err != nil {
		return nil, false
	}
	var e fileEntry
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, false
	}
	if c.clock().After(e.ExpiresAt) {
		return nil, false
	}
	return e.Records, true
}

// Set writes records with a TTL.
//
// The write goes to a temporary file and is then renamed, which is atomic on
// the same filesystem. A crash mid-write therefore leaves the old entry intact
// instead of a half-written file that every later read has to reject.
func (c *FileCache) Set(key string, recs []Record, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	b, err := json.Marshal(fileEntry{ExpiresAt: c.clock().Add(ttl), Records: recs})
	if err != nil {
		return
	}
	final := c.path(key)
	tmp, err := os.CreateTemp(c.dir, ".tmp-*")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return
	}
	if err := os.Rename(tmpName, final); err != nil {
		os.Remove(tmpName)
	}
}

// Purge deletes expired entries and returns how many went.
//
// Nothing calls it automatically: a background goroutine started by a library
// is one the caller cannot see, configure, or stop.
func (c *FileCache) Purge() (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return 0, fmt.Errorf("feedmux: read cache dir: %w", err)
	}
	now := c.clock()
	dropped := 0
	for _, ent := range entries {
		if ent.IsDir() || filepath.Ext(ent.Name()) != ".json" {
			continue
		}
		p := filepath.Join(c.dir, ent.Name())
		b, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var e fileEntry
		if err := json.Unmarshal(b, &e); err != nil || now.After(e.ExpiresAt) {
			// Unparseable entries go too: they can never be served, so keeping
			// them only grows the directory.
			if os.Remove(p) == nil {
				dropped++
			}
		}
	}
	return dropped, nil
}

// Len counts entries on disk, expired ones included.
func (c *FileCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, ent := range entries {
		if !ent.IsDir() && filepath.Ext(ent.Name()) == ".json" {
			n++
		}
	}
	return n
}
