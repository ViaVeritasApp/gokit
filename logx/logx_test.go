package logx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type sink struct {
	mu      sync.Mutex
	entries []map[string]any
	status  int
	block   chan struct{}
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.block != nil {
		<-s.block
	}
	body, _ := io.ReadAll(r.Body)
	var e map[string]any
	_ = json.Unmarshal(body, &e)
	s.mu.Lock()
	s.entries = append(s.entries, e)
	status := s.status
	s.mu.Unlock()
	if status == 0 {
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
}

func (s *sink) all() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any{}, s.entries...)
}

func newTest(t *testing.T, s *sink, level slog.Level) (*Logger, *bytes.Buffer) {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	var out bytes.Buffer
	l := New(Options{
		Service: "bridge-gateway", Environment: "development", Version: "v1.0.0", Pod: "bridge-gateway-abc",
		Level: level, Stdout: &out, Stderr: io.Discard, IntakeURL: srv.URL,
	})
	return l, &out
}

func TestWritesStdoutAndIntake(t *testing.T) {
	s := &sink{}
	l, out := newTest(t, s, slog.LevelInfo)

	l.With("bridge", "b-1").WithGroup("req").Info("connected", "ms", 12, "err", errors.New("boom"))
	l.Warn("slow")
	l.Error("failed")
	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("stdout has %d lines: %s", len(lines), out)
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if first["msg"] != "connected" || first["service"] != "bridge-gateway" || first["bridge"] != "b-1" {
		t.Errorf("stdout line = %v", first)
	}

	entries := s.all()
	if len(entries) != 3 {
		t.Fatalf("intake got %d entries", len(entries))
	}
	sev := map[string]map[string]any{}
	for _, e := range entries {
		if e["service"] != "bridge-gateway" || e["environment"] != "development" {
			t.Errorf("labels = %v", e)
		}
		sev[e["severity"].(string)] = e["metadata"].(map[string]any)
	}
	info := sev["info"]
	if info == nil || sev["warning"] == nil || sev["error"] == nil {
		t.Fatalf("severities = %v", entries)
	}
	if info["message"] != "connected" || info["bridge"] != "b-1" || info["pod"] != "bridge-gateway-abc" || info["version"] != "v1.0.0" {
		t.Errorf("metadata = %v", info)
	}
	req, _ := info["req"].(map[string]any)
	if req == nil || req["ms"] != float64(12) || req["err"] != "boom" {
		t.Errorf("grouped attrs = %v", info["req"])
	}
	if _, err := time.Parse(time.RFC3339Nano, info["time"].(string)); err != nil {
		t.Errorf("time = %v", info["time"])
	}
}

func TestDebugStaysOnStdout(t *testing.T) {
	s := &sink{}
	l, out := newTest(t, s, slog.LevelDebug)
	l.Debug("details")
	_ = l.Close(context.Background())
	if !strings.Contains(out.String(), "details") {
		t.Error("debug line missing from stdout")
	}
	if n := len(s.all()); n != 0 {
		t.Errorf("intake got %d entries for a debug line", n)
	}
}

func TestRedactsSecretsInBothOutputs(t *testing.T) {
	s := &sink{}
	l, out := newTest(t, s, slog.LevelInfo)
	l.Info("open", "ticket", "eyJhbGciOi.x.y", "client_secret", "s3cr3t", slog.Group("rtc", "sdp", "v=0", "session", "s-1"))
	_ = l.Close(context.Background())

	for _, leaked := range []string{"eyJhbGciOi", "s3cr3t", "v=0"} {
		if strings.Contains(out.String(), leaked) {
			t.Errorf("stdout holds %q: %s", leaked, out)
		}
	}
	raw, _ := json.Marshal(s.all())
	for _, leaked := range []string{"eyJhbGciOi", "s3cr3t", "v=0"} {
		if strings.Contains(string(raw), leaked) {
			t.Errorf("intake holds %q: %s", leaked, raw)
		}
	}
	if !strings.Contains(string(raw), `"session":"s-1"`) {
		t.Errorf("a plain key was redacted: %s", raw)
	}
}

func TestRedactsAGroupNamedLikeASecret(t *testing.T) {
	s := &sink{}
	l, out := newTest(t, s, slog.LevelInfo)
	l.Info("open", slog.Group("ticket", "raw", "eyJraw"))
	l.WithGroup("credentials").Info("loaded", "value", "hunter2")
	_ = l.Close(context.Background())
	raw, _ := json.Marshal(s.all())
	for _, leaked := range []string{"eyJraw", "hunter2"} {
		if strings.Contains(out.String(), leaked) || strings.Contains(string(raw), leaked) {
			t.Errorf("%q leaked: stdout %s intake %s", leaked, out, raw)
		}
	}
}

func TestNoIntakeWithoutURLOrForUnknownEnvironment(t *testing.T) {
	for _, o := range []Options{
		{Service: "links-edge", Environment: "development"},
		{Service: "links-edge", Environment: "local", IntakeURL: "http://127.0.0.1:1"},
	} {
		var out bytes.Buffer
		o.Stdout = &out
		l := New(o)
		l.Info("hello")
		if l.intake != nil {
			t.Errorf("intake built for %+v", o)
		}
		if !strings.Contains(out.String(), "hello") {
			t.Error("stdout missing the line")
		}
		if err := l.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}
}

func TestFullQueueDropsWithoutBlocking(t *testing.T) {
	s := &sink{block: make(chan struct{})}
	srv := httptest.NewServer(s)
	defer srv.Close()
	l := New(Options{
		Service: "links-edge", Environment: "production", Stdout: io.Discard, Stderr: io.Discard,
		IntakeURL: srv.URL, QueueSize: 2, Workers: 1,
	})
	start := time.Now()
	for range 50 {
		l.Info("visit")
	}
	if time.Since(start) > time.Second {
		t.Error("logging blocked on a stuck intake")
	}
	if l.Dropped() == 0 {
		t.Error("nothing counted as dropped")
	}
	close(s.block)
	_ = l.Close(context.Background())
}

func TestRefusedEntriesAreCounted(t *testing.T) {
	s := &sink{status: http.StatusUnprocessableEntity}
	var stderr bytes.Buffer
	srv := httptest.NewServer(s)
	defer srv.Close()
	l := New(Options{Service: "links-edge", Environment: "staging", Stdout: io.Discard, Stderr: &stderr, IntakeURL: srv.URL})
	l.Info("one")
	l.Info("two")
	_ = l.Close(context.Background())
	if l.Dropped() != 2 {
		t.Errorf("Dropped = %d", l.Dropped())
	}
	if c := strings.Count(stderr.String(), "log intake refused"); c != 1 {
		t.Errorf("complained %d times, want once a minute", c)
	}
}

func TestCloseGivesUpWhenContextEnds(t *testing.T) {
	s := &sink{block: make(chan struct{})}
	srv := httptest.NewServer(s)
	defer srv.Close()
	defer close(s.block) // before srv.Close, which waits for the blocked handler
	l := New(Options{Service: "links-edge", Environment: "production", Stdout: io.Discard, Stderr: io.Discard, IntakeURL: srv.URL, Workers: 1})
	l.Info("a")
	l.Info("b")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := l.Close(ctx); err == nil {
		t.Error("Close returned nil with entries stuck")
	}
	l.Info("after close")
}

func TestParseLevel(t *testing.T) {
	if l, err := ParseLevel("warn"); err != nil || l != slog.LevelWarn {
		t.Errorf("ParseLevel(warn) = %v, %v", l, err)
	}
	if _, err := ParseLevel("loud"); err == nil {
		t.Error("ParseLevel(loud) accepted")
	}
}

// flaky answers each post with the next status in its list, then 204.
type flaky struct {
	mu       sync.Mutex
	statuses []int
	posts    int
	accepted int
}

func (f *flaky) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	f.mu.Lock()
	f.posts++
	status := http.StatusNoContent
	if len(f.statuses) > 0 {
		status, f.statuses = f.statuses[0], f.statuses[1:]
	}
	if status/100 == 2 {
		f.accepted++
	}
	f.mu.Unlock()
	w.WriteHeader(status)
}

func (f *flaky) counts() (posts, accepted int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.posts, f.accepted
}

func retryLogger(url string, waits []time.Duration, stderr io.Writer) *Logger {
	return New(Options{
		Service: "webhook-dispatcher", Environment: "development", Stdout: io.Discard, Stderr: stderr,
		IntakeURL: url, Workers: 1, retryWaits: waits,
	})
}

func TestRefusedConnectionIsTriedAgain(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens: the first post is refused, as a pod's first line is

	var stderr bytes.Buffer
	l := retryLogger("http://"+addr, []time.Duration{300 * time.Millisecond, 300 * time.Millisecond}, &stderr)
	start := time.Now()
	l.Info("started")
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("logging waited for the intake")
	}

	time.Sleep(100 * time.Millisecond)
	ln, err = net.Listen("tcp", addr)
	if err != nil {
		t.Skipf("the port was taken meanwhile: %v", err)
	}
	f := &flaky{}
	srv := httptest.NewUnstartedServer(f)
	_ = srv.Listener.Close()
	srv.Listener = ln
	srv.Start()
	defer srv.Close()

	if err := l.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, accepted := f.counts(); accepted != 1 {
		t.Errorf("accepted %d entries, want the one refused at first", accepted)
	}
	if l.Dropped() != 0 || stderr.Len() != 0 {
		t.Errorf("Dropped = %d, stderr %q", l.Dropped(), stderr.String())
	}
}

func TestServerErrorIsTriedAgain(t *testing.T) {
	f := &flaky{statuses: []int{http.StatusServiceUnavailable, http.StatusBadGateway}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	l := retryLogger(srv.URL, []time.Duration{time.Millisecond, time.Millisecond}, io.Discard)
	l.Info("one")
	_ = l.Close(context.Background())
	if posts, accepted := f.counts(); posts != 3 || accepted != 1 || l.Dropped() != 0 {
		t.Errorf("posts %d, accepted %d, dropped %d", posts, accepted, l.Dropped())
	}
}

func TestClientErrorIsNotTriedAgain(t *testing.T) {
	f := &flaky{statuses: []int{http.StatusBadRequest}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	l := retryLogger(srv.URL, []time.Duration{time.Millisecond, time.Millisecond}, io.Discard)
	l.Info("one")
	_ = l.Close(context.Background())
	if posts, _ := f.counts(); posts != 1 || l.Dropped() != 1 {
		t.Errorf("posts %d, dropped %d", posts, l.Dropped())
	}
}

func TestDroppedOnlyAfterTheLastTry(t *testing.T) {
	f := &flaky{statuses: []int{500, 500, 500, 500}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	var stderr bytes.Buffer
	l := retryLogger(srv.URL, []time.Duration{150 * time.Millisecond, 150 * time.Millisecond}, &stderr)
	l.Info("one")
	time.Sleep(100 * time.Millisecond)
	if l.Dropped() != 0 {
		t.Error("counted as dropped before the last try")
	}
	_ = l.Close(context.Background())
	if posts, _ := f.counts(); posts != 3 || l.Dropped() != 1 {
		t.Errorf("posts %d, dropped %d", posts, l.Dropped())
	}
	if c := strings.Count(stderr.String(), "log intake refused"); c != 1 {
		t.Errorf("complained %d times", c)
	}
}

func TestCloseCutsTheWaitBetweenTries(t *testing.T) {
	f := &flaky{statuses: []int{503, 503, 503}}
	srv := httptest.NewServer(f)
	defer srv.Close()
	var stderr bytes.Buffer
	l := retryLogger(srv.URL, []time.Duration{time.Minute, time.Minute}, &stderr)
	l.Info("one")
	l.Info("two")
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := l.Close(ctx)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Close took %s past its context", took)
	}
	deadline := time.Now().Add(time.Second)
	for l.Dropped() != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if l.Dropped() != 2 {
		t.Errorf("Dropped = %d, want both", l.Dropped())
	}
	if stderr.Len() != 0 {
		t.Errorf("complained about the shutdown: %q", stderr.String())
	}
}
