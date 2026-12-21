package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
	"github.com/ViaVeritasApp/gokit/internalhttp"
)

func testApp(t *testing.T, extra map[string]string) *App {
	t.Helper()
	env := map[string]string{
		"ENVIRONMENT": "development", "PORT": "0", "INTERNAL_PORT": "0",
		"SHUTDOWN_DRAIN": "100ms", "SHUTDOWN_TIMEOUT": "2s", "K8S_POD": "links-edge-0",
	}
	for k, v := range extra {
		env[k] = v
	}
	return NewWith("links-edge", config.FromMap(env))
}

func get(t *testing.T, url, token string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

func TestRunServesAndStopsInOrder(t *testing.T) {
	a := testApp(t, map[string]string{"CALLER_TOKEN_API": "pair"})
	var mu sync.Mutex
	var order []string
	note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }

	a.Public(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "public") }))
	a.Internal(internalhttp.CallersFromEnv(a.Config, "api"), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "hello "+internalhttp.Caller(r.Context()))
	}))
	a.Go("ticker", func(ctx context.Context) error { <-ctx.Done(); note("worker"); return ctx.Err() })
	a.OnStop("postgres", func(context.Context) error { note("postgres"); return nil })
	a.OnStop("clickhouse writer", func(context.Context) error { note("clickhouse writer"); return nil })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	<-a.Started()
	pub := "http://" + a.Addr("public").String()
	in := "http://" + a.Addr("internal").String()

	if code, body := get(t, pub+"/anything", ""); code != 200 || body != "public" {
		t.Errorf("public = %d %s", code, body)
	}
	if code, _ := get(t, pub+"/readyz", ""); code != 200 {
		t.Errorf("readyz = %d", code)
	}
	if code, body := get(t, in+"/x", "pair"); code != 200 || body != "hello api" {
		t.Errorf("internal = %d %s", code, body)
	}
	if code, _ := get(t, in+"/x", "nope"); code != 401 {
		t.Errorf("internal with a wrong token = %d", code)
	}

	cancel()
	<-a.Stopping()
	if code, _ := get(t, pub+"/readyz", ""); code != 503 {
		t.Errorf("readyz while draining = %d", code)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}
	if got := strings.Join(order, ","); got != "worker,clickhouse writer,postgres" {
		t.Errorf("stop order = %s", got)
	}
	if code, _ := get(t, pub+"/healthz", ""); code != 0 {
		t.Error("the public server still answers after Run returned")
	}
}

func TestWorkerFailureStopsTheApp(t *testing.T) {
	a := testApp(t, nil)
	a.Public(http.NotFoundHandler())
	a.Go("queue", func(ctx context.Context) error { return errors.New("redis gone") })
	closed := false
	a.OnStop("pool", func(context.Context) error { closed = true; return nil })
	err := a.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "redis gone") {
		t.Errorf("Run = %v", err)
	}
	if !closed {
		t.Error("OnStop didn't run after a failure")
	}
}

func TestSettingsProblemsStopBeforeListening(t *testing.T) {
	a := NewWith("links-edge", config.FromMap(map[string]string{"LOG_LEVEL": "loud", "PORT": "0"}))
	a.Config.Required("POSTGRES_HOST")
	a.Public(http.NotFoundHandler())
	err := a.Run(context.Background())
	for _, want := range []string{"ENVIRONMENT", "LOG_LEVEL", "POSTGRES_HOST"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Run = %v, lacks %s", err, want)
		}
	}
	if a.Addr("public") != nil {
		t.Error("it listened with wrong settings")
	}
}

func TestInFlightRequestFinishes(t *testing.T) {
	a := testApp(t, nil)
	release := make(chan struct{})
	a.Public(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = io.WriteString(w, "finished")
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	<-a.Started()
	url := fmt.Sprintf("http://%s/slow", a.Addr("public"))
	got := make(chan string, 1)
	go func() { _, body := get(t, url, ""); got <- body }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	time.Sleep(200 * time.Millisecond) // past the drain, into Shutdown
	close(release)
	if body := <-got; body != "finished" {
		t.Errorf("in-flight request = %q", body)
	}
	if err := <-done; err != nil {
		t.Errorf("Run = %v", err)
	}
}

func TestBusyPortFails(t *testing.T) {
	a := testApp(t, nil)
	a.Public(http.NotFoundHandler())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	<-a.Started()
	_, port, _ := net.SplitHostPort(a.Addr("public").String())
	b := testApp(t, map[string]string{"PORT": port})
	b.Public(http.NotFoundHandler())
	if err := b.Run(context.Background()); err == nil {
		t.Error("a busy port was accepted")
	}
	cancel()
	<-done
}

func TestDrainEndsHijackedConnectionsBeforeOnStop(t *testing.T) {
	a := testApp(t, nil)
	var mu sync.Mutex
	var order []string
	note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }

	held := make(chan net.Conn, 1)
	a.Public(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		held <- conn
	}))
	a.OnDrain("sockets", func(ctx context.Context) error {
		note("drain starts")
		if _, ok := ctx.Deadline(); !ok {
			t.Error("the drain's context has no deadline")
		}
		conn := <-held
		time.Sleep(300 * time.Millisecond) // past SHUTDOWN_DRAIN: the servers stop meanwhile
		_ = conn.Close()
		note("connections closed")
		return nil
	})
	a.Go("ticker", func(ctx context.Context) error { <-ctx.Done(); note("worker"); return ctx.Err() })
	a.OnStop("redis", func(context.Context) error { note("redis"); return nil })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	<-a.Started()
	conn, err := net.Dial("tcp", a.Addr("public").String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = io.WriteString(conn, "GET /ws HTTP/1.1\r\nHost: x\r\n\r\n")
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
	if got := strings.Join(order, ","); got != "drain starts,worker,connections closed,redis" {
		t.Errorf("order = %s", got)
	}
}

func TestDrainPastTheDeadlineDoesNotHoldTheStop(t *testing.T) {
	a := testApp(t, map[string]string{"SHUTDOWN_TIMEOUT": "200ms"})
	a.Public(http.NotFoundHandler())
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	a.OnDrain("stuck", func(ctx context.Context) error { <-release; return nil })
	stopped := make(chan struct{})
	a.OnStop("redis", func(context.Context) error { close(stopped); return nil })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	<-a.Started()
	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run waited for a drain past the deadline")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("stopping took %s", took)
	}
	select {
	case <-stopped:
	default:
		t.Error("OnStop didn't run")
	}
}
