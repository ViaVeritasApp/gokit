// Package ttlcache is the API's TtlCache: entries lapse a while after they are written, and once the cache is full
// the oldest written goes first. A pod keeps what Redis or Postgres answered here for a few seconds or minutes.
package ttlcache

import (
	"container/list"
	"sync"
	"time"
)

// Cache holds at most max entries. It is safe for concurrent use.
type Cache[K comparable, V any] struct {
	mu  sync.Mutex
	max int
	ttl time.Duration
	// Now is the clock, for tests. Set it before the cache is used.
	Now     func() time.Time
	entries map[K]*list.Element
	order   *list.List
}

type entry[K comparable, V any] struct {
	key   K
	value V
	until time.Time
}

// New builds a cache of at most max entries, each kept ttl unless SetFor says otherwise.
func New[K comparable, V any](max int, ttl time.Duration) *Cache[K, V] {
	return &Cache[K, V]{max: max, ttl: ttl, Now: time.Now, entries: map[K]*list.Element{}, order: list.New()}
}

// Get answers key's value while it hasn't lapsed. A lapsed entry is removed.
func (c *Cache[K, V]) Get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var zero V
	element, ok := c.entries[key]
	if !ok {
		return zero, false
	}
	e := element.Value.(*entry[K, V])
	if c.Now().After(e.until) {
		c.order.Remove(element)
		delete(c.entries, key)
		return zero, false
	}
	return e.value, true
}

// Set keeps value for the cache's ttl.
func (c *Cache[K, V]) Set(key K, value V) { c.SetFor(key, value, c.ttl) }

// SetFor keeps value for ttl. Writing a key again makes it the newest; when the cache is full, the oldest written
// goes, lapsed or not.
func (c *Cache[K, V]) SetFor(key K, value V, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[key]; ok {
		c.order.Remove(element)
		delete(c.entries, key)
	}
	if len(c.entries) >= c.max {
		if oldest := c.order.Front(); oldest != nil {
			c.order.Remove(oldest)
			delete(c.entries, oldest.Value.(*entry[K, V]).key)
		}
	}
	c.entries[key] = c.order.PushBack(&entry[K, V]{key: key, value: value, until: c.Now().Add(ttl)})
}

// Delete forgets key.
func (c *Cache[K, V]) Delete(key K) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if element, ok := c.entries[key]; ok {
		c.order.Remove(element)
		delete(c.entries, key)
	}
}

// DeleteWhere drops every entry whose value matches.
func (c *Cache[K, V]) DeleteWhere(match func(V) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, element := range c.entries {
		if match(element.Value.(*entry[K, V]).value) {
			c.order.Remove(element)
			delete(c.entries, key)
		}
	}
}
