package internalhttp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
)

func echoCaller() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in map[string]any
		_ = json.NewDecoder(r.Body).Decode(&in)
		_ = json.NewEncoder(w).Encode(map[string]any{"caller": Caller(r.Context()), "path": r.URL.Path, "q": r.URL.RawQuery, "in": in})
	})
}

func TestMiddleware(t *testing.T) {
	callers := NewCallers(map[string]string{"api": "tok-api", "bridge-gateway": "tok-gw", "links-edge": ""})
	srv := httptest.NewServer(callers.Middleware(echoCaller()))
	defer srv.Close()

	call := func(auth string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/internal/x", strings.NewReader(`{}`))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return res.StatusCode, string(b)
	}

	if code, body := call("Bearer tok-api"); code != 200 || !strings.Contains(body, `"caller":"api"`) {
		t.Errorf("api: %d %s", code, body)
	}
	if code, body := call("bearer tok-gw"); code != 200 || !strings.Contains(body, `"caller":"bridge-gateway"`) {
		t.Errorf("gateway: %d %s", code, body)
	}
	for _, auth := range []string{"", "Bearer", "Bearer ", "Bearer tok-ap", "Bearer tok-api2", "Basic tok-api", "tok-api"} {
		if code, _ := call(auth); code != http.StatusUnauthorized {
			t.Errorf("%q: %d, want 401", auth, code)
		}
	}
	if n := len(callers.Names()); n != 2 {
		t.Errorf("Names = %v: an empty token must not count", callers.Names())
	}
}

func TestNoTokensRefusesEverything(t *testing.T) {
	callers := CallersFromEnv(config.FromMap(map[string]string{}), "api")
	srv := httptest.NewServer(callers.Middleware(echoCaller()))
	defer srv.Close()
	req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
	req.Header.Set("Authorization", "Bearer ")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUnauthorized {
		t.Errorf("status %d, want 401", res.StatusCode)
	}
}

func TestOnly(t *testing.T) {
	callers := NewCallers(map[string]string{"api": "a", "bridge-gateway": "g"})
	srv := httptest.NewServer(callers.Middleware(Only(echoCaller(), "api")))
	defer srv.Close()
	for tok, want := range map[string]int{"a": 200, "g": 403} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL, nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Errorf("token %s: %d, want %d", tok, res.StatusCode, want)
		}
	}
}

func TestClientRoundTrip(t *testing.T) {
	callers := NewCallers(map[string]string{"bridge-gateway": "pair-token"})
	srv := httptest.NewServer(callers.Middleware(echoCaller()))
	defer srv.Close()

	l := config.FromMap(map[string]string{"BRIDGE_INGEST_TOKEN": "pair-token", "BRIDGE_INGEST_INTERNAL_URL": srv.URL + "/"})
	c := ClientFromEnv(l, "bridge-ingest", ClientOptions{})
	if err := l.Err(); err != nil {
		t.Fatal(err)
	}
	var out struct {
		Caller, Path, Q string
		In              map[string]any
	}
	if err := c.JSON(context.Background(), http.MethodPost, "/internal/metrics?batch=1", map[string]any{"n": 3}, &out); err != nil {
		t.Fatal(err)
	}
	if out.Caller != "bridge-gateway" || out.Path != "/internal/metrics" || out.Q != "batch=1" || out.In["n"] != float64(3) {
		t.Errorf("answer = %+v", out)
	}
}

func TestClientFromEnvDefaultsAndErrors(t *testing.T) {
	l := config.FromMap(map[string]string{"API_TOKEN": "t"})
	c := ClientFromEnv(l, "api", ClientOptions{})
	if l.Err() != nil || c == nil || c.base.String() != "http://api:8081" {
		t.Fatalf("default base = %v, %v", c, l.Err())
	}
	l = config.FromMap(map[string]string{})
	if ClientFromEnv(l, "bridge-ingest", ClientOptions{}) != nil || !strings.Contains(l.Err().Error(), "BRIDGE_INGEST_TOKEN") {
		t.Errorf("missing token: %v", l.Err())
	}
	l = config.FromMap(map[string]string{"API_TOKEN": "t", "API_INTERNAL_URL": "ftp://x"})
	if ClientFromEnv(l, "api", ClientOptions{}) != nil || l.Err() == nil {
		t.Error("a non-http base was accepted")
	}
}

func TestClientStatusErrorAndLimits(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gone":
			http.Error(w, "no such session", http.StatusNotFound)
		case "/big":
			_, _ = w.Write([]byte(`"` + strings.Repeat("x", 2000) + `"`))
		case "/redirect":
			http.Redirect(w, r, "http://example.invalid/", http.StatusFound)
		}
	}))
	defer srv.Close()
	c, err := NewClient("api", srv.URL, "t", ClientOptions{MaxResponse: 100})
	if err != nil {
		t.Fatal(err)
	}
	err = c.JSON(context.Background(), http.MethodGet, "/gone", nil, nil)
	if !IsStatus(err, http.StatusNotFound) || !strings.Contains(err.Error(), "no such session") {
		t.Errorf("404 = %v", err)
	}
	var s string
	if err := c.JSON(context.Background(), http.MethodGet, "/big", nil, &s); err == nil || !strings.Contains(err.Error(), "more than 100 bytes") {
		t.Errorf("big = %v", err)
	}
	if err := c.JSON(context.Background(), http.MethodGet, "/redirect", nil, nil); !IsStatus(err, http.StatusFound) {
		t.Errorf("redirect followed or misreported: %v", err)
	}
	if _, err := c.NewRequest(context.Background(), http.MethodGet, "http://other/x", nil); err == nil {
		t.Error("an absolute path was accepted")
	}
	pod, err := c.At("http://10.12.2.7:8081")
	if err != nil || pod.base.Host != "10.12.2.7:8081" || c.base.Host == "10.12.2.7:8081" {
		t.Errorf("At = %v, %v", pod, err)
	}
}

func TestAuthorize(t *testing.T) {
	c, err := NewClient("api", "http://api:8081", "pair", ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h := http.Header{"Authorization": {"Bearer the-callers-own"}}
	c.Authorize(h)
	if got := h.Values("Authorization"); len(got) != 1 || got[0] != "Bearer pair" {
		t.Errorf("Authorization = %q", got)
	}
}

func TestForwarder(t *testing.T) {
	callers := NewCallers(map[string]string{"bridge-gateway": "pod-pair"})
	type seen struct{ caller, path, query, hop, forwarded, cookie string }
	got := make(chan seen, 1)
	callee := httptest.NewServer(callers.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- seen{Caller(r.Context()), r.URL.Path, r.URL.RawQuery, r.Header.Get("X-Hop"), r.Header.Get("X-Forwarded-For"), r.Header.Get("Cookie")}
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "taken")
	})))
	defer callee.Close()

	c, err := NewClient("bridge-gateway", "http://bridge-gateway:8081", "pod-pair", ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	target, _ := url.Parse(callee.URL)
	fwd := c.Forwarder(ForwardOptions{
		Target:  func(*http.Request) *url.URL { return target },
		Rewrite: func(pr *httputil.ProxyRequest) { pr.Out.Header.Set("X-Hop", "1") },
	})
	front := httptest.NewServer(fwd)
	defer front.Close()

	req, _ := http.NewRequest(http.MethodPost, front.URL+"/v1/bridges/b/ask?x=1", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer the-api-token")
	req.Header.Set("X-Forwarded-For", "198.51.100.7")
	req.Header.Set("Cookie", "kept=1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusAccepted || string(body) != "taken" {
		t.Fatalf("answer = %d %s", res.StatusCode, body)
	}
	s := <-got
	if s.caller != "bridge-gateway" || s.path != "/v1/bridges/b/ask" || s.query != "x=1" || s.hop != "1" || s.forwarded != "" || s.cookie != "kept=1" {
		t.Errorf("the callee saw %+v", s)
	}
}

func TestForwarderUnreachable(t *testing.T) {
	c, err := NewClient("bridge-gateway", "http://127.0.0.1:1", "pod-pair", ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fwd := c.Forwarder(ForwardOptions{
		DialTimeout: 500 * time.Millisecond,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, "offline")
		},
	})
	w := httptest.NewRecorder()
	fwd.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/bridges/b", nil))
	if w.Code != http.StatusConflict || w.Body.String() != "offline" {
		t.Errorf("answer = %d %s", w.Code, w.Body.String())
	}
}
