package logx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// intake posts entries to the log intake from a bounded queue.
type intake struct {
	url         string
	service     string
	environment string
	pod         string
	version     string
	client      *http.Client
	stderr      io.Writer

	mu      sync.RWMutex
	closed  bool
	queue   chan []byte
	wg      sync.WaitGroup
	dropped atomic.Uint64

	complainMu   sync.Mutex
	lastComplain time.Time
}

func newIntake(o Options) *intake {
	if o.QueueSize <= 0 {
		o.QueueSize = 2048
	}
	if o.Workers <= 0 {
		o.Workers = 2
	}
	if o.Timeout <= 0 {
		o.Timeout = 5 * time.Second
	}
	in := &intake{
		url:         o.IntakeURL,
		service:     o.Service,
		environment: o.Environment,
		pod:         o.Pod,
		version:     o.Version,
		client:      &http.Client{Timeout: o.Timeout},
		stderr:      o.Stderr,
		queue:       make(chan []byte, o.QueueSize),
	}
	for range o.Workers {
		in.wg.Add(1)
		go in.work()
	}
	return in
}

type entry struct {
	Service     string         `json:"service"`
	Severity    string         `json:"severity"`
	Environment string         `json:"environment"`
	Metadata    map[string]any `json:"metadata"`
}

func (in *intake) send(sev string, meta map[string]any) {
	if in.pod != "" {
		meta["pod"] = in.pod
	}
	if in.version != "" {
		meta["version"] = in.version
	}
	body, err := json.Marshal(entry{Service: in.service, Severity: sev, Environment: in.environment, Metadata: meta})
	if err != nil {
		in.dropped.Add(1)
		return
	}
	in.mu.RLock()
	defer in.mu.RUnlock()
	if in.closed {
		in.dropped.Add(1)
		return
	}
	select {
	case in.queue <- body:
	default:
		in.dropped.Add(1)
	}
}

func (in *intake) work() {
	defer in.wg.Done()
	for body := range in.queue {
		if err := in.post(body); err != nil {
			in.dropped.Add(1)
			in.complain(err)
		}
	}
}

func (in *intake) post(body []byte) error {
	req, err := http.NewRequest(http.MethodPost, in.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := in.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return fmt.Errorf("status %d: %s", res.StatusCode, bytes.TrimSpace(msg))
	}
	_, _ = io.Copy(io.Discard, res.Body)
	return nil
}

// complain writes the intake's trouble to stderr, not through the logger, so a broken intake never feeds itself.
func (in *intake) complain(err error) {
	in.complainMu.Lock()
	defer in.complainMu.Unlock()
	if time.Since(in.lastComplain) < time.Minute {
		return
	}
	in.lastComplain = time.Now()
	line, _ := json.Marshal(map[string]any{
		"time": time.Now().UTC().Format(time.RFC3339Nano), "level": "WARN", "service": in.service,
		"msg": "log intake refused an entry", "error": err.Error(), "dropped": in.dropped.Load(),
	})
	_, _ = fmt.Fprintln(in.stderr, string(line))
}

func (in *intake) close(ctx context.Context) error {
	in.mu.Lock()
	if !in.closed {
		in.closed = true
		close(in.queue)
	}
	in.mu.Unlock()

	done := make(chan struct{})
	go func() { in.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		left := uint64(len(in.queue))
		in.dropped.Add(left)
		return fmt.Errorf("logx: %d entries not posted: %w", left, ctx.Err())
	}
}
