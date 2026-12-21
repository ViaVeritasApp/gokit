package internalhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
)

// DefaultPort is every service's internal port, the API's included.
const DefaultPort = 8081

// Client calls one callee with the pair's token.
type Client struct {
	callee      string
	base        *url.URL
	token       string
	http        *http.Client
	maxResponse int64
}

// ClientOptions tunes a Client.
type ClientOptions struct {
	// Timeout bounds a whole call. Default 10s. A call with its own context deadline ends at the earlier one.
	Timeout time.Duration
	// MaxResponse bounds the body JSON reads. Default 8 MiB.
	MaxResponse int64
	// Transport replaces the default transport, for tests.
	Transport http.RoundTripper
}

// NewClient builds a client for callee at baseURL (`http://bridge-ingest:8081`).
func NewClient(callee, baseURL, token string, o ClientOptions) (*Client, error) {
	if token == "" {
		return nil, fmt.Errorf("internalhttp: no token for %s", callee)
	}
	u, err := parseBase(baseURL)
	if err != nil {
		return nil, fmt.Errorf("internalhttp: %s: %w", callee, err)
	}
	if o.Timeout <= 0 {
		o.Timeout = 10 * time.Second
	}
	if o.MaxResponse <= 0 {
		o.MaxResponse = 8 << 20
	}
	return &Client{
		callee: callee,
		base:   u,
		token:  token,
		http: &http.Client{
			Timeout:   o.Timeout,
			Transport: o.Transport,
			// The token would follow a redirect; a callee never sends one.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		maxResponse: o.MaxResponse,
	}, nil
}

// ClientFromEnv builds the client for callee from `<CALLEE>_TOKEN` (required) and `<CALLEE>_INTERNAL_URL` (default
// `http://<callee>:8081`, the callee's Service in the same namespace). Problems go to the loader.
func ClientFromEnv(l *config.Loader, callee string, o ClientOptions) *Client {
	name := config.EnvName(callee)
	token := l.Required(name + "_TOKEN")
	base := l.String(name+"_INTERNAL_URL", fmt.Sprintf("http://%s:%d", callee, DefaultPort))
	if token == "" {
		return nil
	}
	c, err := NewClient(callee, base, token, o)
	if err != nil {
		l.Fail(name+"_INTERNAL_URL", "%v", err)
		return nil
	}
	return c
}

func parseBase(s string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimRight(s, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("base URL %q is not http(s)://host[:port]", s)
	}
	return u, nil
}

// At is the same client aimed at another address of the callee: one gateway pod forwarding to another by its IP.
func (c *Client) At(baseURL string) (*Client, error) {
	u, err := parseBase(baseURL)
	if err != nil {
		return nil, err
	}
	cp := *c
	cp.base = u
	return &cp, nil
}

// Callee is who this client calls.
func (c *Client) Callee() string { return c.callee }

// NewRequest builds a request to path on the callee, with the token set.
func (c *Client) NewRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	ref, err := url.Parse(path)
	if err != nil || ref.IsAbs() || ref.Host != "" {
		return nil, fmt.Errorf("internalhttp: path %q must be relative", path)
	}
	u := *c.base
	u.Path = strings.TrimRight(c.base.Path, "/") + "/" + strings.TrimLeft(ref.Path, "/")
	u.RawQuery = ref.RawQuery
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	c.Authorize(req.Header)
	return req, nil
}

// Authorize sets the pair token on h, replacing any Authorization there, for a request the client doesn't build
// itself.
func (c *Client) Authorize(h http.Header) { h.Set("Authorization", "Bearer "+c.token) }

// Do sends a request built by NewRequest. The caller closes the body.
func (c *Client) Do(req *http.Request) (*http.Response, error) {
	return c.http.Do(req)
}

// StatusError is a callee's answer outside 2xx.
type StatusError struct {
	Callee string
	Method string
	Path   string
	Status int
	Body   string // the first 512 bytes
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s %s: status %d: %s", e.Callee, e.Method, e.Path, e.Status, e.Body)
}

// IsStatus says whether err is a StatusError with that status.
func IsStatus(err error, status int) bool {
	var se *StatusError
	return errors.As(err, &se) && se.Status == status
}

// JSON sends in as JSON (nil sends no body) and decodes a 2xx answer into out (nil discards it).
func (c *Client) JSON(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("internalhttp: encoding the request to %s: %w", c.callee, err)
		}
		body = bytes.NewReader(b)
	}
	req, err := c.NewRequest(ctx, method, path, body)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	res, err := c.Do(req)
	if err != nil {
		return fmt.Errorf("internalhttp: %s %s %s: %w", c.callee, method, req.URL.Path, err)
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		return &StatusError{Callee: c.callee, Method: method, Path: req.URL.Path, Status: res.StatusCode, Body: string(bytes.TrimSpace(msg))}
	}
	if out == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, c.maxResponse))
		return nil
	}
	lr := &io.LimitedReader{R: res.Body, N: c.maxResponse + 1}
	if err := json.NewDecoder(lr).Decode(out); err != nil {
		if lr.N <= 0 {
			return fmt.Errorf("internalhttp: %s answered more than %d bytes", c.callee, c.maxResponse)
		}
		return fmt.Errorf("internalhttp: decoding the answer of %s: %w", c.callee, err)
	}
	return nil
}
