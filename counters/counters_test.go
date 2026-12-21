package counters

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

func logged(t *testing.T, buf *bytes.Buffer) []string {
	t.Helper()
	var lines []string
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func testLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey && len(groups) == 0 {
				return slog.Attr{}
			}
			return a
		},
	}))
}

func TestReportOrderAndReset(t *testing.T) {
	var buf bytes.Buffer
	log := testLogger(&buf)
	c := New("claimed", "delivered", "largest_body_bytes")
	c.Inc("delivered")
	c.Add("forwards", 3)
	c.Inc("claimed")
	c.Add("claimed", 2)
	c.Max("largest_body_bytes", 512)
	c.Max("largest_body_bytes", 100)
	if c.Get("claimed") != 3 || c.Get("largest_body_bytes") != 512 || c.Get("unknown") != 0 {
		t.Errorf("Get: %d %d", c.Get("claimed"), c.Get("largest_body_bytes"))
	}
	c.Report(log, "the last minute", "connections", 7)
	c.Report(log, "the last minute")
	c.Max("largest_body_bytes", 100)
	c.Report(log, "the last minute")
	lines := logged(t, &buf)
	want := []string{
		`{"level":"INFO","msg":"the last minute","connections":7,"claimed":3,"delivered":1,"largest_body_bytes":512,"forwards":3}`,
		`{"level":"INFO","msg":"the last minute","largest_body_bytes":100}`,
	}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("logged\n%s\nwant\n%s", strings.Join(lines, "\n"), strings.Join(want, "\n"))
	}
}

func TestReportWithGaugesOnly(t *testing.T) {
	var buf bytes.Buffer
	New().Report(testLogger(&buf), "the last minute", "connections", 0)
	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil || got["connections"] != float64(0) {
		t.Errorf("logged %q", buf.String())
	}
}

func TestTakeSkipsZero(t *testing.T) {
	c := New("a", "b")
	c.Add("a", 0)
	c.Add("c", 0)
	if attrs := c.Take(); len(attrs) != 0 {
		t.Errorf("Take = %v", attrs)
	}
	if len(c.names) != 2 {
		t.Errorf("adding 0 named a counter: %v", c.names)
	}
}

func TestNilCountsNothing(t *testing.T) {
	var c *Counters
	c.Inc("a")
	c.Max("b", 3)
	if c.Get("a") != 0 || c.Take() != nil {
		t.Error("a nil Counters counted")
	}
}

func TestConcurrentCounts(t *testing.T) {
	c := New()
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 1000 {
				c.Inc("a")
				c.Max("max", int64(i))
			}
		}()
	}
	wg.Wait()
	attrs := c.Take()
	if len(attrs) != 4 || attrs[1] != int64(8000) || attrs[3] != int64(999) {
		t.Errorf("Take = %v", attrs)
	}
}
