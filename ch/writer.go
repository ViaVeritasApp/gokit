package ch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// ErrFull is Add refusing a row because too many wait to be written.
var ErrFull = errors.New("ch: writer full")

// ErrClosed is Add after Close.
var ErrClosed = errors.New("ch: writer closed")

// WriterOptions tunes a Writer.
type WriterOptions struct {
	// MaxRows sends a table's batch as soon as it holds this many rows. Default 1000.
	MaxRows int
	// FlushEvery sends whatever waits at least this often. Default 1s.
	FlushEvery time.Duration
	// MaxPending bounds the rows held, sending ones included; Add answers ErrFull past it. Default 50 000.
	MaxPending int
	// Retries is how many times a failed batch is sent again before it is dropped. Default 3.
	Retries int
	// Log reports dropped batches. Default slog.Default().
	Log *slog.Logger
	// OnDrop, when set, is told of every dropped batch.
	OnDrop func(table string, rows int, err error)
}

// Writer collects rows per table and writes them in batches, from one goroutine.
type Writer struct {
	c *Client
	o WriterOptions

	mu      sync.Mutex
	buf     map[string][][]byte
	pending int
	closed  bool

	kick chan struct{}
	stop chan struct{}
	done chan struct{}
}

// NewWriter starts a writer. Close it on shutdown so what it holds is written.
func NewWriter(c *Client, o WriterOptions) *Writer {
	if o.MaxRows <= 0 {
		o.MaxRows = 1000
	}
	if o.FlushEvery <= 0 {
		o.FlushEvery = time.Second
	}
	if o.MaxPending <= 0 {
		o.MaxPending = 50_000
	}
	if o.Retries < 0 {
		o.Retries = 0
	} else if o.Retries == 0 {
		o.Retries = 3
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	w := &Writer{
		c: c, o: o, buf: map[string][][]byte{},
		kick: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
	go w.loop()
	return w
}

// Add queues a row for table. The row is encoded at once, so the caller may reuse it.
func (w *Writer) Add(table string, row any) error {
	if !identifier.MatchString(table) {
		return fmt.Errorf("ch: table name %q", table)
	}
	b, err := json.Marshal(row)
	if err != nil {
		return fmt.Errorf("ch: encoding a %s row: %w", table, err)
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	if w.pending >= w.o.MaxPending {
		w.mu.Unlock()
		return ErrFull
	}
	w.buf[table] = append(w.buf[table], b)
	w.pending++
	full := len(w.buf[table]) >= w.o.MaxRows
	w.mu.Unlock()
	if full {
		select {
		case w.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// Pending is how many rows wait or are being written.
func (w *Writer) Pending() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.pending
}

// Close writes everything held and stops. When ctx ends first, what is left is dropped and the error says how much.
func (w *Writer) Close(ctx context.Context) error {
	w.mu.Lock()
	if !w.closed {
		w.closed = true
		close(w.stop)
	}
	w.mu.Unlock()
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("ch: %d rows not written: %w", w.Pending(), ctx.Err())
	}
}

func (w *Writer) loop() {
	defer close(w.done)
	t := time.NewTicker(w.o.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			w.flush(false)
		case <-w.kick:
			w.flush(true)
		case <-w.stop:
			w.flush(false)
			return
		}
	}
}

// flush sends what is held: every table, or with onlyFull only those at MaxRows.
func (w *Writer) flush(onlyFull bool) {
	w.mu.Lock()
	batches := map[string][][]byte{}
	for table, rows := range w.buf {
		if len(rows) == 0 || (onlyFull && len(rows) < w.o.MaxRows) {
			continue
		}
		batches[table] = rows
		delete(w.buf, table)
	}
	w.mu.Unlock()

	for table, rows := range batches {
		for start := 0; start < len(rows); start += w.o.MaxRows {
			end := min(start+w.o.MaxRows, len(rows))
			w.send(table, rows[start:end])
		}
	}
}

func (w *Writer) send(table string, rows [][]byte) {
	var err error
	backoff := 200 * time.Millisecond
	for attempt := 0; attempt <= w.o.Retries; attempt++ {
		if attempt > 0 {
			time.Sleep(backoff)
			backoff *= 3
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err = w.c.insertLines(ctx, table, rows)
		cancel()
		if err == nil {
			break
		}
		var che *Error
		if errors.As(err, &che) && che.Status >= 400 && che.Status < 500 {
			break // refused for what it is (a missing grant, a bad row): sending again changes nothing
		}
	}
	if err != nil {
		w.o.Log.Error("clickhouse batch dropped", "table", table, "rows", len(rows), "err", err)
		if w.o.OnDrop != nil {
			w.o.OnDrop(table, len(rows), err)
		}
	}
	w.mu.Lock()
	w.pending -= len(rows)
	w.mu.Unlock()
}
