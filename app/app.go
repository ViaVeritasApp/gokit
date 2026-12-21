// Package app runs a service: its settings, logger, probes, public and internal servers, background workers, and
// a graceful shutdown in a fixed order.
//
// A service's main reads like this:
//
//	a := app.New("links-edge")
//	db, _ := pg.Open(ctx, pg.OptionsFromEnv(a.Config, a.Name))
//	a.Health.Add("postgres", pg.Check(db))
//	a.OnStop("postgres", func(context.Context) error { db.Close(); return nil })
//	a.Public(publicHandler)
//	a.Internal(internalhttp.CallersFromEnv(a.Config, "api"), internalHandler)
//	a.Main() // checks the settings, runs until SIGTERM, exits non-zero on failure
//
// On SIGTERM or SIGINT: /readyz turns 503, the OnDrain functions start, the app waits SHUTDOWN_DRAIN (5 s) so
// Kubernetes takes the pod out of its Services, then stops the servers (finishing requests in flight) and the
// workers, waits for the OnDrain functions, all within SHUTDOWN_TIMEOUT (20 s), runs the OnStop functions newest
// first (a ClickHouse writer flushes before the pools close), and posts the last log entries. The total fits
// Kubernetes' default 30 s grace period.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
	"github.com/ViaVeritasApp/gokit/health"
	"github.com/ViaVeritasApp/gokit/internalhttp"
	"github.com/ViaVeritasApp/gokit/logx"
)

// Version names the build. Set it at link time:
//
//	go build -ldflags "-X github.com/ViaVeritasApp/gokit/app.Version=$TAG"
var Version = "dev"

// App is one running service.
type App struct {
	Name        string
	Environment string
	Pod         string
	Version     string

	Config *config.Loader
	Log    *logx.Logger
	Health *health.Checker

	publicAddr   string
	internalAddr string
	drain        time.Duration
	timeout      time.Duration

	mu        sync.Mutex
	servers   []*server
	workers   []worker
	drainers  []closer
	closers   []closer
	stopping  chan struct{}
	started   chan struct{}
	failures  chan error
	listening map[string]net.Addr
}

type server struct {
	name string
	addr string
	srv  *http.Server
	ln   net.Listener
}

type worker struct {
	name string
	fn   func(context.Context) error
}

type closer struct {
	name string
	fn   func(context.Context) error
}

// New reads the common settings (ENVIRONMENT, LOG_LEVEL, LOKI_URL, K8S_POD, PORT, INTERNAL_PORT, SHUTDOWN_DRAIN,
// SHUTDOWN_TIMEOUT) and builds the logger and the probes. Problems wait in Config until Main or CheckConfig reports
// them, together with the service's own.
func New(service string) *App { return NewWith(service, config.New()) }

// NewWith is New reading another loader, for tests.
func NewWith(service string, l *config.Loader) *App {
	env := l.String("ENVIRONMENT", "")
	if env == "" {
		l.Fail("ENVIRONMENT", "required, one of development, staging, production")
	} else {
		env = l.OneOf("ENVIRONMENT", "", config.Environments...)
	}
	level, err := logx.ParseLevel(l.String("LOG_LEVEL", "info"))
	if err != nil {
		l.Fail("LOG_LEVEL", "use debug, info, warn or error")
	}
	pod := l.String("K8S_POD", hostname())
	log := logx.New(logx.Options{
		Service: service, Environment: env, Version: Version, Pod: pod, Level: level,
		IntakeURL: l.String("LOKI_URL", ""),
	})
	port := l.Int("PORT", 8080)
	internalPort := l.Int("INTERNAL_PORT", internalhttp.DefaultPort)
	a := &App{
		Name: service, Environment: env, Pod: pod, Version: Version,
		Config: l, Log: log, Health: health.New(log.Logger),
		publicAddr:   ":" + strconv.Itoa(port),
		internalAddr: ":" + strconv.Itoa(internalPort),
		drain:        l.Duration("SHUTDOWN_DRAIN", 5*time.Second),
		timeout:      l.Duration("SHUTDOWN_TIMEOUT", 20*time.Second),
		stopping:     make(chan struct{}),
		started:      make(chan struct{}),
		failures:     make(chan error, 16),
		listening:    map[string]net.Addr{},
	}
	return a
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}

// CheckConfig returns every settings problem found so far.
func (a *App) CheckConfig() error { return a.Config.Err() }

func newHTTPServer(h http.Handler, log *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    64 << 10,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		// No ReadTimeout or WriteTimeout: WebSockets and streams live for hours. Handlers bound their own work.
	}
}

// Public serves h on PORT (8080), with /healthz and /readyz in front of it.
func (a *App) Public(h http.Handler) {
	mux := http.NewServeMux()
	a.Health.Mount(mux)
	mux.Handle("/", h)
	a.addServer("public", a.publicAddr, mux)
}

// Internal serves h on INTERNAL_PORT (8081), each request checked against the callers' pair tokens.
func (a *App) Internal(callers *internalhttp.Callers, h http.Handler) {
	if len(callers.Names()) == 0 {
		a.Log.Warn("no CALLER_TOKEN_* set: the internal port refuses every call")
	}
	a.addServer("internal", a.internalAddr, callers.Middleware(h))
}

// Serve adds another server, for a service with a third port.
func (a *App) Serve(name, addr string, h http.Handler) { a.addServer(name, addr, h) }

func (a *App) addServer(name, addr string, h http.Handler) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.servers = append(a.servers, &server{name: name, addr: addr, srv: newHTTPServer(h, a.Log.Logger)})
}

// Go runs fn until shutdown, when its context is cancelled. An error other than the cancellation stops the app.
func (a *App) Go(name string, fn func(ctx context.Context) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.workers = append(a.workers, worker{name, fn})
}

// OnDrain runs fn when shutdown starts, beside the drain wait, for the connections a server's Shutdown doesn't wait
// for: the hijacked ones, such as WebSockets. fn tells its peers to go and returns once they have, or when ctx ends at
// the shutdown deadline. The app waits for every OnDrain function after the servers and workers stop and before the
// first OnStop step, so the datastores are still open while the connections end.
func (a *App) OnDrain(name string, fn func(ctx context.Context) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.drainers = append(a.drainers, closer{name, fn})
}

// OnStop runs fn during shutdown, after the servers and workers have stopped, newest first.
func (a *App) OnStop(name string, fn func(ctx context.Context) error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closers = append(a.closers, closer{name, fn})
}

// Stopping is closed when shutdown starts: a WebSocket handler watches it to say goodbye to its peer.
func (a *App) Stopping() <-chan struct{} { return a.stopping }

// Started is closed once every server listens.
func (a *App) Started() <-chan struct{} { return a.started }

// Addr is where a server listens, once Started; for tests that listen on port 0.
func (a *App) Addr(name string) net.Addr {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.listening[name]
}

// Main checks the settings, runs until SIGTERM or SIGINT, and exits with 1 when anything failed.
func (a *App) Main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := a.Run(ctx); err != nil {
		os.Exit(1)
	}
}

// Run starts everything and blocks until ctx ends or a server or worker fails, then shuts down.
func (a *App) Run(ctx context.Context) error {
	if err := a.CheckConfig(); err != nil {
		a.Log.Error("settings are wrong", "err", err)
		_ = a.closeLog()
		return err
	}

	a.mu.Lock()
	servers := append([]*server{}, a.servers...)
	workers := append([]worker{}, a.workers...)
	a.mu.Unlock()

	for _, s := range servers {
		ln, err := net.Listen("tcp", s.addr)
		if err != nil {
			for _, o := range servers {
				if o.ln != nil {
					_ = o.ln.Close()
				}
			}
			a.Log.Error("cannot listen", "server", s.name, "addr", s.addr, "err", err)
			_ = a.closeLog()
			return err
		}
		s.ln = ln
		a.mu.Lock()
		a.listening[s.name] = ln.Addr()
		a.mu.Unlock()
	}

	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	var serving, working sync.WaitGroup
	for _, s := range servers {
		serving.Add(1)
		go func() {
			defer serving.Done()
			if err := s.srv.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.fail(fmt.Errorf("server %s: %w", s.name, err))
			}
		}()
	}
	for _, w := range workers {
		working.Add(1)
		go func() {
			defer working.Done()
			if err := w.fn(workCtx); err != nil && !errors.Is(err, context.Canceled) {
				a.fail(fmt.Errorf("worker %s: %w", w.name, err))
			}
		}()
	}
	close(a.started)
	addrs := map[string]string{}
	for _, s := range servers {
		addrs[s.name] = s.ln.Addr().String()
	}
	a.Log.Info("started", "environment", a.Environment, "listening", addrs, "workers", len(workers))

	var failure error
	select {
	case <-ctx.Done():
		a.Log.Info("stopping")
	case failure = <-a.failures:
		a.Log.Error("stopping after a failure", "err", failure)
	}

	a.Health.SetDraining()
	close(a.stopping)
	wait := time.Duration(0)
	if failure == nil && a.drain > 0 {
		wait = a.drain
	}
	shutCtx, cancel := context.WithTimeout(context.Background(), wait+a.timeout)
	defer cancel()

	a.mu.Lock()
	drainers := append([]closer{}, a.drainers...)
	a.mu.Unlock()
	var draining sync.WaitGroup
	for _, d := range drainers {
		draining.Add(1)
		go func() {
			defer draining.Done()
			if err := d.fn(shutCtx); err != nil {
				a.Log.Warn("drain step failed", "step", d.name, "err", err)
			}
		}()
	}
	if wait > 0 {
		time.Sleep(wait)
	}
	var shut sync.WaitGroup
	for _, s := range servers {
		shut.Add(1)
		go func() {
			defer shut.Done()
			if err := s.srv.Shutdown(shutCtx); err != nil {
				a.Log.Warn("server did not finish its requests in time", "server", s.name, "err", err)
				_ = s.srv.Close()
			}
		}()
	}
	cancelWork()
	shut.Wait()
	serving.Wait()
	if !waitTimeout(&working, shutCtx) {
		a.Log.Warn("workers still running at the shutdown deadline")
	}
	if !waitTimeout(&draining, shutCtx) {
		a.Log.Warn("connections still open at the shutdown deadline")
	}

	a.mu.Lock()
	closers := append([]closer{}, a.closers...)
	a.mu.Unlock()
	for i := len(closers) - 1; i >= 0; i-- {
		c := closers[i]
		if err := c.fn(shutCtx); err != nil {
			a.Log.Warn("stop step failed", "step", c.name, "err", err)
		}
	}

	// Failures reported while stopping are logged, but only the one that stopped the app decides the exit code.
	for {
		select {
		case err := <-a.failures:
			a.Log.Warn("failure while stopping", "err", err)
			continue
		default:
		}
		break
	}
	a.Log.Info("stopped")
	_ = a.closeLog()
	return failure
}

func (a *App) fail(err error) {
	select {
	case a.failures <- err:
	default:
	}
}

func (a *App) closeLog() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return a.Log.Close(ctx)
}

func waitTimeout(wg *sync.WaitGroup, ctx context.Context) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}
