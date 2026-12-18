// Package ch writes to and reads from the environment's one ClickHouse over its HTTP interface (CLICKHOUSE_URL,
// port 8123), with the service's own user (plan section 18).
//
// Rows travel as JSONEachRow, gzip-compressed. Each service's user already has async_insert = 1,
// wait_for_async_insert = 1 and max_execution_time = 30 set on the server, so an insert returns once ClickHouse has
// it, and many small inserts from many pods are merged into few parts. Writer batches on top of that for the
// fire-and-forget paths (visits, events); Insert is for paths that answer only after the write (bridge-ingest).
package ch

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
)

// Options is where and as whom to connect.
type Options struct {
	URL      string // http://clickhouse:8123
	Database string
	User     string
	Password string
	// Timeout bounds one request. Default 30s, the users' max_execution_time.
	Timeout time.Duration
	// Transport replaces the default transport, for tests.
	Transport http.RoundTripper
}

// OptionsFromEnv reads CLICKHOUSE_URL, CLICKHOUSE_DATABASE, CLICKHOUSE_USERNAME and CLICKHOUSE_PASSWORD.
func OptionsFromEnv(l *config.Loader) Options {
	return Options{
		URL:      l.Required("CLICKHOUSE_URL"),
		Database: l.Required("CLICKHOUSE_DATABASE"),
		User:     l.Required("CLICKHOUSE_USERNAME"),
		Password: l.Required("CLICKHOUSE_PASSWORD"),
	}
}

// Client talks to one ClickHouse database.
type Client struct {
	base     *url.URL
	database string
	user     string
	password string
	http     *http.Client
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// New builds a client; it doesn't connect.
func New(o Options) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(o.URL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("ch: CLICKHOUSE_URL %q is not http(s)://host:port", o.URL)
	}
	if u.User != nil {
		return nil, errors.New("ch: CLICKHOUSE_URL must not hold credentials")
	}
	if !identifier.MatchString(o.Database) {
		return nil, fmt.Errorf("ch: database name %q", o.Database)
	}
	if o.Timeout <= 0 {
		o.Timeout = 30 * time.Second
	}
	return &Client{
		base: u, database: o.Database, user: o.User, password: o.Password,
		http: &http.Client{Timeout: o.Timeout, Transport: o.Transport},
	}, nil
}

// Error is ClickHouse refusing a request.
type Error struct {
	Status int
	Code   string // X-ClickHouse-Exception-Code
	Body   string // the first 512 bytes
}

func (e *Error) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("clickhouse: status %d, code %s: %s", e.Status, e.Code, e.Body)
	}
	return fmt.Sprintf("clickhouse: status %d: %s", e.Status, e.Body)
}

func (c *Client) do(ctx context.Context, query string, params map[string]string, body io.Reader, gzipped bool) (*http.Response, error) {
	q := url.Values{}
	q.Set("database", c.database)
	q.Set("query", query)
	q.Set("date_time_input_format", "best_effort")
	for k, v := range params {
		if !identifier.MatchString(k) {
			return nil, fmt.Errorf("ch: parameter name %q", k)
		}
		q.Set("param_"+k, v)
	}
	u := *c.base
	u.Path = strings.TrimRight(u.Path, "/") + "/"
	u.RawQuery = q.Encode()
	method := http.MethodGet
	if body != nil {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-ClickHouse-User", c.user)
	req.Header.Set("X-ClickHouse-Key", c.password)
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ch: %w", err)
	}
	if res.StatusCode != http.StatusOK {
		defer res.Body.Close()
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return nil, &Error{Status: res.StatusCode, Code: res.Header.Get("X-ClickHouse-Exception-Code"), Body: string(bytes.TrimSpace(msg))}
	}
	return res, nil
}

// Insert writes rows (anything encoding/json encodes into one object each) into table and returns once ClickHouse
// has them.
func (c *Client) Insert(ctx context.Context, table string, rows ...any) error {
	lines := make([][]byte, 0, len(rows))
	for _, r := range rows {
		b, err := json.Marshal(r)
		if err != nil {
			return fmt.Errorf("ch: encoding a %s row: %w", table, err)
		}
		lines = append(lines, b)
	}
	return c.insertLines(ctx, table, lines)
}

func (c *Client) insertLines(ctx context.Context, table string, lines [][]byte) error {
	if !identifier.MatchString(table) {
		return fmt.Errorf("ch: table name %q", table)
	}
	if len(lines) == 0 {
		return nil
	}
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	for _, l := range lines {
		_, _ = zw.Write(l)
		_, _ = zw.Write([]byte{'\n'})
	}
	if err := zw.Close(); err != nil {
		return err
	}
	res, err := c.do(ctx, fmt.Sprintf("INSERT INTO `%s`.`%s` FORMAT JSONEachRow", c.database, table), nil, &buf, true)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, res.Body)
	return res.Body.Close()
}

// Query runs a SELECT and calls row with each row's JSON. Values come in as {name:Type} placeholders filled from
// params (ClickHouse's own binding: `WHERE bridge_id = {bridge:UUID}` with params {"bridge": id}), never pasted into
// the SQL. Don't end the query with FORMAT; it is added.
func (c *Client) Query(ctx context.Context, sql string, params map[string]string, row func(json.RawMessage) error) error {
	res, err := c.do(ctx, strings.TrimRight(strings.TrimSpace(sql), ";")+" FORMAT JSONEachRow", params, nil, false)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		if !json.Valid(line) {
			// ClickHouse reports an error met while streaming as plain text after the rows it sent.
			return &Error{Status: res.StatusCode, Code: res.Header.Get("X-ClickHouse-Exception-Code"), Body: string(truncate(line, 512))}
		}
		if err := row(json.RawMessage(append([]byte(nil), line...))); err != nil {
			return err
		}
	}
	return sc.Err()
}

// Ping runs SELECT 1 as the service's user, so it checks the login too. It is the readiness check.
func (c *Client) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return c.Query(ctx, "SELECT 1 AS ok", nil, func(json.RawMessage) error { return nil })
}

func truncate(b []byte, n int) []byte {
	if len(b) > n {
		return b[:n]
	}
	return b
}
