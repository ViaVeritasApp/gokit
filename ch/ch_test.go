package ch

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
)

// fakeCH records inserts the way ClickHouse's HTTP interface receives them.
type fakeCH struct {
	mu       sync.Mutex
	rows     map[string][]map[string]any
	inserts  int
	failNext atomic.Int32
	status   int
	query    func(w http.ResponseWriter, r *http.Request)
}

func (f *fakeCH) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("X-ClickHouse-User") != "links_edge" || r.Header.Get("X-ClickHouse-Key") != "pw" {
		w.Header().Set("X-ClickHouse-Exception-Code", "516")
		http.Error(w, "Authentication failed", http.StatusUnauthorized)
		return
	}
	if r.URL.Query().Get("database") != "viaveritas" {
		http.Error(w, "wrong database", http.StatusBadRequest)
		return
	}
	q := r.URL.Query().Get("query")
	if r.Method == http.MethodGet {
		f.query(w, r)
		return
	}
	if n := f.failNext.Load(); n > 0 {
		f.failNext.Add(-1)
		status := f.status
		if status == 0 {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "try later", status)
		return
	}
	var table string
	if _, err := fmt.Sscanf(q, "INSERT INTO `viaveritas`.%s FORMAT JSONEachRow", &table); err != nil {
		http.Error(w, "bad query "+q, http.StatusBadRequest)
		return
	}
	table = strings.Trim(table, "`")
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, "bad gzip", http.StatusBadRequest)
			return
		}
		body = zr
	}
	sc := bufio.NewScanner(body)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rows == nil {
		f.rows = map[string][]map[string]any{}
	}
	f.inserts++
	for sc.Scan() {
		var row map[string]any
		if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
			http.Error(w, "bad row", http.StatusBadRequest)
			return
		}
		f.rows[table] = append(f.rows[table], row)
	}
}

func (f *fakeCH) count(table string) (rows, inserts int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.rows[table]), f.inserts
}

func newClient(t *testing.T, f *fakeCH) *Client {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	l := config.FromMap(map[string]string{
		"CLICKHOUSE_URL": srv.URL, "CLICKHOUSE_DATABASE": "viaveritas", "CLICKHOUSE_USERNAME": "links_edge", "CLICKHOUSE_PASSWORD": "pw",
	})
	o := OptionsFromEnv(l)
	if err := l.Err(); err != nil {
		t.Fatal(err)
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type visit struct {
	LinkID string    `json:"link_id"`
	At     time.Time `json:"ts"`
}

func TestInsert(t *testing.T) {
	f := &fakeCH{}
	c := newClient(t, f)
	if err := c.Insert(context.Background(), "link_visit", visit{"l-1", time.Now()}, visit{"l-2", time.Now()}); err != nil {
		t.Fatal(err)
	}
	if rows, inserts := f.count("link_visit"); rows != 2 || inserts != 1 {
		t.Errorf("rows %d inserts %d", rows, inserts)
	}
	if err := c.Insert(context.Background(), "link_visit; DROP TABLE x", visit{}); err == nil {
		t.Error("a table name with SQL in it was accepted")
	}
}

func TestErrorsCarryClickHouseCode(t *testing.T) {
	f := &fakeCH{}
	c := newClient(t, f)
	c.user = "someone_else"
	err := c.Insert(context.Background(), "link_visit", visit{})
	var che *Error
	if !errors.As(err, &che) || che.Status != http.StatusUnauthorized || che.Code != "516" {
		t.Errorf("err = %v", err)
	}
	if _, err := New(Options{URL: "http://u:p@clickhouse:8123", Database: "viaveritas"}); err == nil {
		t.Error("credentials in the URL were accepted")
	}
	if _, err := New(Options{URL: "clickhouse:8123", Database: "viaveritas"}); err == nil {
		t.Error("a URL without a scheme was accepted")
	}
}

func TestQueryBindsParameters(t *testing.T) {
	f := &fakeCH{query: func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if !strings.HasSuffix(q.Get("query"), " FORMAT JSONEachRow") || q.Get("param_bridge") != "b-1" {
			http.Error(w, "unexpected "+q.Encode(), http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "{\"cpu\":1.5}\n{\"cpu\":2}\n")
	}}
	c := newClient(t, f)
	var got []float64
	err := c.Query(context.Background(), "SELECT cpu FROM bridge_metric WHERE bridge_id = {bridge:String};",
		map[string]string{"bridge": "b-1"}, func(raw json.RawMessage) error {
			var r struct{ CPU float64 }
			if err := json.Unmarshal(raw, &r); err != nil {
				return err
			}
			got = append(got, r.CPU)
			return nil
		})
	if err != nil || len(got) != 2 || got[1] != 2 {
		t.Errorf("got %v, %v", got, err)
	}
	if err := c.Query(context.Background(), "SELECT 1", map[string]string{"x;y": "1"}, nil); err == nil {
		t.Error("a bad parameter name was accepted")
	}
}

func TestQueryReportsAnErrorAfterRows(t *testing.T) {
	f := &fakeCH{query: func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "{\"ok\":1}\nCode: 241. DB::Exception: Memory limit exceeded\n")
	}}
	c := newClient(t, f)
	n := 0
	err := c.Query(context.Background(), "SELECT 1", nil, func(json.RawMessage) error { n++; return nil })
	if err == nil || !strings.Contains(err.Error(), "Memory limit") || n != 1 {
		t.Errorf("n %d err %v", n, err)
	}
	if err := c.Ping(context.Background()); err == nil {
		t.Error("Ping passed over an error")
	}
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestWriterFlushesOnSizeAndTime(t *testing.T) {
	f := &fakeCH{}
	w := NewWriter(newClient(t, f), WriterOptions{MaxRows: 3, FlushEvery: time.Hour, Log: quiet()})
	for i := range 3 {
		if err := w.Add("link_visit", visit{LinkID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { r, _ := f.count("link_visit"); return r == 3 })

	w2 := NewWriter(newClient(t, f), WriterOptions{MaxRows: 100, FlushEvery: 20 * time.Millisecond, Log: quiet()})
	_ = w2.Add("sharing_visit", visit{LinkID: "s"})
	waitFor(t, func() bool { r, _ := f.count("sharing_visit"); return r == 1 })
	_ = w.Close(context.Background())
	_ = w2.Close(context.Background())
}

func TestWriterCloseWritesEverything(t *testing.T) {
	f := &fakeCH{}
	w := NewWriter(newClient(t, f), WriterOptions{MaxRows: 1000, FlushEvery: time.Hour, Log: quiet()})
	for range 2500 {
		_ = w.Add("link_visit", visit{LinkID: "x"})
	}
	if err := w.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	rows, inserts := f.count("link_visit")
	if rows != 2500 || inserts < 3 {
		t.Errorf("rows %d in %d inserts, want 2500 in batches of at most 1000", rows, inserts)
	}
	if err := w.Add("link_visit", visit{}); !errors.Is(err, ErrClosed) {
		t.Errorf("Add after Close = %v", err)
	}
}

func TestWriterRetriesThenDrops(t *testing.T) {
	f := &fakeCH{}
	f.failNext.Store(1)
	w := NewWriter(newClient(t, f), WriterOptions{FlushEvery: time.Hour, Retries: 2, Log: quiet()})
	_ = w.Add("link_visit", visit{})
	_ = w.Close(context.Background())
	if r, _ := f.count("link_visit"); r != 1 {
		t.Errorf("a batch that failed once was not sent again: %d rows", r)
	}

	f2 := &fakeCH{status: http.StatusForbidden}
	f2.failNext.Store(10)
	var dropped atomic.Int32
	w2 := NewWriter(newClient(t, f2), WriterOptions{FlushEvery: time.Hour, Retries: 3, Log: quiet(),
		OnDrop: func(string, int, error) { dropped.Add(1) }})
	_ = w2.Add("link_visit", visit{})
	_ = w2.Close(context.Background())
	if dropped.Load() != 1 || f2.failNext.Load() != 9 {
		t.Errorf("a refused batch: dropped %d, tried %d times, want dropped once and tried once", dropped.Load(), 10-f2.failNext.Load())
	}
	if w2.Pending() != 0 {
		t.Errorf("Pending = %d after a drop", w2.Pending())
	}
}

func TestWriterFull(t *testing.T) {
	f := &fakeCH{}
	w := NewWriter(newClient(t, f), WriterOptions{MaxRows: 1000, MaxPending: 2, FlushEvery: time.Hour, Log: quiet()})
	defer w.Close(context.Background())
	_ = w.Add("link_visit", visit{})
	_ = w.Add("link_visit", visit{})
	if err := w.Add("link_visit", visit{}); !errors.Is(err, ErrFull) {
		t.Errorf("third Add = %v, want ErrFull", err)
	}
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
