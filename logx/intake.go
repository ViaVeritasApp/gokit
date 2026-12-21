package logx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// retryWaits space the tries of one entry: three tries over five seconds, so a pod's first lines outlive the moment
// its network rules aren't in place yet.
var retryWaits = []time.Duration{time.Second, 4 * time.Second}

// intake posts entries to the log intake from a bounded queue.
type intake struct {
	url         string
	service     string
	environment string
	pod         string
	version     string
	client      *http.Client
	stderr      io.Writer

	// waits are the pauses before each try after the first.
	waits []time.Duration

	mu      sync.RWMutex
	closed  bool
	queue   chan []byte
	wg      sync.WaitGroup
	dropped atomic.Uint64
	posting atomic.Int64
	// abort ends the posts in flight and the waits between tries, once Close's context has ended.
	aborted context.Context
	abort   context.CancelFunc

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
	if o.retryWaits == nil {
		o.retryWaits = retryWaits
	}
	in := &intake{
		url:         o.IntakeURL,
		service:     o.Service,
		environment: o.Environment,
		pod:         o.Pod,
		version:     o.Version,
		client:      &http.Client{Timeout: o.Timeout},
		stderr:      o.Stderr,
		waits:       o.retryWaits,
		queue:       make(chan []byte, o.QueueSize),
	}
	in.aborted, in.abort = context.WithCancel(context.Background())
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
		in.posting.Add(1)
		if err := in.deliver(body); err != nil {
			in.dropped.Add(1)
			if in.aborted.Err() == nil {
				in.complain(err)
			}
		}
		in.posting.Add(-1)
	}
}

// deliver posts body, trying again after a refused connection, a timeout or a 5xx. A 4xx is the entry's own fault
// and is never sent again. The worker holds the entry while it waits, so what waits is bounded by the queue and the
// workers.
func (in *intake) deliver(body []byte) error {
	for try := 0; ; try++ {
		err := in.post(body)
		if err == nil || !retryable(err) || try >= len(in.waits) || in.aborted.Err() != nil {
			return err
		}
		pause := time.NewTimer(in.waits[try])
		select {
		case <-pause.C:
		case <-in.aborted.Done():
			pause.Stop()
			return err
		}
	}
}

type statusError struct {
	status int
	body   []byte
}

func (e *statusError) Error() string { return fmt.Sprintf("status %d: %s", e.status, e.body) }

// transportError is a post that got no answer: refused, reset or timed out.
type transportError struct{ err error }

func (e *transportError) Error() string { return e.err.Error() }
func (e *transportError) Unwrap() error { return e.err }

func retryable(err error) bool {
	var se *statusError
	if errors.As(err, &se) {
		return se.status >= 500
	}
	var te *transportError
	return errors.As(err, &te)
}

func (in *intake) post(body []byte) error {
	req, err := http.NewRequestWithContext(in.aborted, http.MethodPost, in.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := in.client.Do(req)
	if err != nil {
		return &transportError{err}
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return &statusError{status: res.StatusCode, body: bytes.TrimSpace(msg)}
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
		in.abort()
		return nil
	case <-ctx.Done():
		in.abort()
		// The queue is closed, so this ends once it is empty. An entry a worker takes meanwhile is counted there.
		var left uint64
		for range in.queue {
			left++
		}
		in.dropped.Add(left)
		return fmt.Errorf("logx: %d entries not posted: %w", left+uint64(max(in.posting.Load(), 0)), ctx.Err())
	}
}
