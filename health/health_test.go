package health

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func get(t *testing.T, h http.Handler) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	return rec.Code, rec.Body.String()
}

func TestReadiness(t *testing.T) {
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.ttl = 0
	var pgDown atomic.Bool
	c.Add("postgres", func(context.Context) error {
		if pgDown.Load() {
			return errors.New("dial tcp 10.43.0.5:5432: connection refused")
		}
		return nil
	})
	c.Add("redis", func(context.Context) error { return nil })

	if code, _ := get(t, c.Ready()); code != 200 {
		t.Errorf("ready = %d", code)
	}
	pgDown.Store(true)
	code, body := get(t, c.Ready())
	if code != 503 || !strings.Contains(body, `"failing":["postgres"]`) {
		t.Errorf("postgres down = %d %s", code, body)
	}
	if strings.Contains(body, "10.43.0.5") {
		t.Error("the answer holds the check's error")
	}
	pgDown.Store(false)
	c.SetDraining()
	if code, body := get(t, c.Ready()); code != 503 || !strings.Contains(body, "stopping") {
		t.Errorf("draining = %d %s", code, body)
	}
	if code, _ := get(t, c.Live()); code != 200 {
		t.Errorf("live while draining = %d", code)
	}
}

func TestChecksRunAtMostOncePerSecond(t *testing.T) {
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)))
	var runs atomic.Int32
	c.Add("clickhouse", func(context.Context) error { runs.Add(1); return nil })
	for range 20 {
		get(t, c.Ready())
	}
	if runs.Load() != 1 {
		t.Errorf("ran %d times", runs.Load())
	}
}

func TestSlowCheckTimesOut(t *testing.T) {
	c := New(slog.New(slog.NewTextHandler(io.Discard, nil)))
	c.timeout = 30 * time.Millisecond
	c.Add("slow", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	start := time.Now()
	if code, _ := get(t, c.Ready()); code != 503 {
		t.Errorf("slow check = %d", code)
	}
	if time.Since(start) > time.Second {
		t.Error("the check wasn't cut off")
	}
}

func TestMount(t *testing.T) {
	c := New(nil)
	mux := http.NewServeMux()
	c.Mount(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	for _, p := range []string{"/healthz", "/readyz"} {
		res, err := http.Get(srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 200 {
			t.Errorf("%s = %d", p, res.StatusCode)
		}
	}
}
