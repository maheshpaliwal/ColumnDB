package engine

import (
	"container/list"
	"sync"

	"coldb/segment"
)

// colCache keeps decoded columns in memory, least recently used first out.
// Segments are immutable, so an entry never goes stale; the cache is a
// disposable copy and the object store stays the only source of truth. A hit
// saves both the request (which the store bills for) and the decode.
type colCache struct {
	mu   sync.Mutex
	max  int64
	size int64
	ll   *list.List
	m    map[string]*list.Element
}

type colEntry struct {
	key  string
	col  segment.Column
	size int64
}

func newColCache(maxBytes int64) *colCache {
	return &colCache{max: maxBytes, ll: list.New(), m: map[string]*list.Element{}}
}

func (c *colCache) get(key string) (segment.Column, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.m[key]
	if !ok {
		return segment.Column{}, false
	}
	c.ll.MoveToFront(el)
	return el.Value.(*colEntry).col, true
}

func (c *colCache) put(key string, col segment.Column) {
	size := colSize(&col)
	if size > c.max {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[key]; ok {
		return
	}
	c.m[key] = c.ll.PushFront(&colEntry{key, col, size})
	c.size += size
	for c.size > c.max {
		el := c.ll.Back()
		e := c.ll.Remove(el).(*colEntry)
		delete(c.m, e.key)
		c.size -= e.size
	}
}

// colSize estimates the memory a decoded column holds.
func colSize(c *segment.Column) int64 {
	n := int64(8*len(c.Ints) + 8*len(c.Floats) + 4*len(c.Codes) + 16*(len(c.Strs)+len(c.Dict)))
	for _, s := range c.Dict {
		n += int64(len(s))
	}
	for _, s := range c.Strs {
		n += int64(len(s))
	}
	return n
}

// resultCache keeps finished results keyed by table, manifest version and
// query. A table's contents only change when its manifest version changes
// (once per write window), so a hit is exact, not approximately fresh.
type resultCache struct {
	mu  sync.Mutex
	max int
	m   map[string]*Result
}

func (c *resultCache) get(key string) *Result {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.m[key]
}

func (c *resultCache) put(key string, r *Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.m) >= c.max {
		clear(c.m) // also drops entries for old manifest versions
	}
	c.m[key] = r
}
