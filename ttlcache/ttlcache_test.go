package ttlcache

import (
	"sync"
	"testing"
	"time"
)

type clock struct{ now time.Time }

func (c *clock) Now() time.Time { return c.now }

func newTest(max int, ttl time.Duration) (*Cache[string, int], *clock) {
	clk := &clock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}
	c := New[string, int](max, ttl)
	c.Now = clk.Now
	return c, clk
}

func TestLapses(t *testing.T) {
	c, clk := newTest(10, 15*time.Second)
	c.Set("a", 1)
	clk.now = clk.now.Add(15 * time.Second)
	if v, ok := c.Get("a"); !ok || v != 1 {
		t.Errorf("at the ttl itself: %d %v, want kept", v, ok)
	}
	clk.now = clk.now.Add(time.Nanosecond)
	if _, ok := c.Get("a"); ok {
		t.Error("kept past its ttl")
	}
}

func TestSetForOwnTTL(t *testing.T) {
	c, clk := newTest(10, time.Minute)
	c.SetFor("short", 1, time.Second)
	c.Set("long", 2)
	clk.now = clk.now.Add(2 * time.Second)
	if _, ok := c.Get("short"); ok {
		t.Error("short kept past its own ttl")
	}
	if _, ok := c.Get("long"); !ok {
		t.Error("long lapsed early")
	}
}

func TestOldestWrittenGoesFirst(t *testing.T) {
	c, _ := newTest(2, time.Minute)
	c.Set("a", 1)
	c.Set("b", 2)
	c.Get("a") // reading doesn't make it newer
	c.Set("c", 3)
	if _, ok := c.Get("a"); ok {
		t.Error("a, the oldest written, was kept")
	}
	c.Set("b", 20) // writing again does
	c.Set("d", 4)
	if _, ok := c.Get("c"); ok {
		t.Error("c was kept over b, written again")
	}
	if v, ok := c.Get("b"); !ok || v != 20 {
		t.Errorf("b = %d %v", v, ok)
	}
}

func TestDeleteAndDeleteWhere(t *testing.T) {
	c, _ := newTest(10, time.Minute)
	for i, k := range []string{"a", "b", "c", "d"} {
		c.Set(k, i)
	}
	c.Delete("a")
	c.DeleteWhere(func(v int) bool { return v%2 == 1 })
	for k, want := range map[string]bool{"a": false, "b": false, "c": true, "d": false} {
		if _, ok := c.Get(k); ok != want {
			t.Errorf("%s kept = %v, want %v", k, ok, want)
		}
	}
	c.Set("e", 5)
	c.Set("f", 6)
	if _, ok := c.Get("c"); !ok {
		t.Error("deleted entries still took room")
	}
}

func TestConcurrentUse(t *testing.T) {
	c := New[int, int](100, time.Minute)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				c.Set(g*1000+i, i)
				c.Get(g*1000 + i/2)
				if i%100 == 0 {
					c.DeleteWhere(func(v int) bool { return v == i })
				}
			}
		}()
	}
	wg.Wait()
	if len(c.entries) > 100 || c.order.Len() != len(c.entries) {
		t.Errorf("%d entries, %d in order", len(c.entries), c.order.Len())
	}
}
