// Package health answers Kubernetes' probes: /healthz (the process runs) and /readyz (it can do its work).
//
// Readiness runs the registered checks (a Postgres ping, a Redis PING, a ClickHouse SELECT 1) at most once a
// second whatever the number of callers, and turns false for good once shutdown starts, so the pod leaves the
// Service's endpoints before its servers stop. The answer names failed checks but never their errors: /readyz is
// reachable through a public host, so the errors go to the log instead.
package health

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Check reports whether one dependency works.
type Check func(context.Context) error

// Checker holds the checks.
type Checker struct {
	mu      sync.Mutex
	checks  map[string]Check
	timeout time.Duration
	ttl     time.Duration
	log     *slog.Logger

	draining atomic.Bool

	cacheMu   sync.Mutex
	cachedAt  time.Time
	cachedBad []string
}

// New makes a Checker. log receives failed checks; nil uses slog.Default().
func New(log *slog.Logger) *Checker {
	if log == nil {
		log = slog.Default()
	}
	return &Checker{checks: map[string]Check{}, timeout: 2 * time.Second, ttl: time.Second, log: log}
}

// Add registers a check under a name such as "postgres".
func (c *Checker) Add(name string, fn Check) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.checks[name] = fn
}

// SetDraining makes /readyz answer 503 from now on.
func (c *Checker) SetDraining() { c.draining.Store(true) }

// Draining says whether shutdown has started.
func (c *Checker) Draining() bool { return c.draining.Load() }

// Failing runs the checks (or reuses the last run, within a second) and returns the names that failed.
func (c *Checker) Failing(ctx context.Context) []string {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	if !c.cachedAt.IsZero() && time.Since(c.cachedAt) < c.ttl {
		return c.cachedBad
	}
	c.mu.Lock()
	checks := make(map[string]Check, len(c.checks))
	for k, v := range c.checks {
		checks[k] = v
	}
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var wg sync.WaitGroup
	var bmu sync.Mutex
	bad := []string{}
	for name, fn := range checks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(ctx); err != nil {
				c.log.Warn("readiness check failed", "check", name, "err", err)
				bmu.Lock()
				bad = append(bad, name)
				bmu.Unlock()
			}
		}()
	}
	wg.Wait()
	sort.Strings(bad)
	c.cachedAt, c.cachedBad = time.Now(), bad
	return bad
}

// Live answers 200 while the process serves at all.
func (c *Checker) Live() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
}

// Ready answers 200 when every check passes and shutdown hasn't started, 503 otherwise.
func (c *Checker) Ready() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.Draining() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "stopping"})
			return
		}
		if bad := c.Failing(r.Context()); len(bad) > 0 {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "unready", "failing": bad})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
}

// Mount adds /healthz and /readyz to mux.
func (c *Checker) Mount(mux *http.ServeMux) {
	mux.Handle("GET /healthz", c.Live())
	mux.Handle("GET /readyz", c.Ready())
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
