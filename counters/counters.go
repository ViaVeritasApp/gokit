// Package counters keeps what a service did, turned away or lost, and logs it once a minute as totals instead of a
// line per event.
package counters

import (
	"log/slog"
	"sync"
	"sync/atomic"
)

// Counters are named counts, each reset when it is taken. A nil *Counters counts nothing. They are safe for
// concurrent use.
type Counters struct {
	mu     sync.Mutex
	names  []string
	values map[string]*atomic.Int64
}

// New builds counters. The names given are logged in that order; any other follows in the order it was first counted.
func New(names ...string) *Counters {
	c := &Counters{values: map[string]*atomic.Int64{}}
	for _, name := range names {
		c.value(name)
	}
	return c
}

func (c *Counters) value(name string) *atomic.Int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[name]
	if !ok {
		v = &atomic.Int64{}
		c.values[name] = v
		c.names = append(c.names, name)
	}
	return v
}

// Add adds n to name. Adding 0 doesn't name a counter.
func (c *Counters) Add(name string, n int64) {
	if c == nil || n == 0 {
		return
	}
	c.value(name).Add(n)
}

// Inc adds 1 to name.
func (c *Counters) Inc(name string) { c.Add(name, 1) }

// Max raises name to n when n is larger: the largest seen since the last Take, such as a body's size.
func (c *Counters) Max(name string, n int64) {
	if c == nil {
		return
	}
	v := c.value(name)
	for {
		seen := v.Load()
		if n <= seen || v.CompareAndSwap(seen, n) {
			return
		}
	}
}

// Get is the count since the last Take or Report.
func (c *Counters) Get(name string) int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.values[name]; ok {
		return v.Load()
	}
	return 0
}

// Take resets every count and returns those above zero as log attributes, name then count, in the counters' order.
func (c *Counters) Take() []any {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	names := append([]string(nil), c.names...)
	c.mu.Unlock()
	var attrs []any
	for _, name := range names {
		c.mu.Lock()
		v := c.values[name]
		c.mu.Unlock()
		if n := v.Swap(0); n > 0 {
			attrs = append(attrs, name, n)
		}
	}
	return attrs
}

// Report takes the counts and logs them at info as msg, after the gauges (what is open now, as attribute pairs). It
// logs nothing when every count is zero and there is no gauge.
func (c *Counters) Report(log *slog.Logger, msg string, gauges ...any) {
	counts := c.Take()
	if len(counts) == 0 && len(gauges) == 0 {
		return
	}
	log.Info(msg, append(append([]any(nil), gauges...), counts...)...)
}
