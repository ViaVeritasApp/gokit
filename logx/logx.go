// Package logx is the logger of every ViaVeritas Go service and of opendns.
//
// It is a log/slog handler that writes each record twice:
//
//   - as one JSON line on stdout, which Alloy already ships to Loki for every pod (`kubectl logs` shows it too);
//   - posted to the log intake (LOKI_URL, `http://logger.monitoring.svc.cluster.local:8080`) in the shape the API
//     uses, `{service, severity, environment, metadata}`, so the service's lines sit beside the API's in Grafana
//     under `service=<name>`.
//
// The intake takes one entry per POST and knows three severities, so debug records stay on stdout. Posting never
// blocks the caller: entries wait in a bounded queue, and when it is full they are dropped and counted. A post that
// can't connect, times out or gets a 5xx is tried again, three tries over five seconds, before it counts as dropped;
// a 4xx is not tried again.
//
// Keys that name a secret (password, token, ticket, cookie…) or a connection address (sdp, candidate) are written as
// "[redacted]" in both outputs, whatever their value, and so is everything in a group with such a name. The check
// reads names only: a struct or map logged whole under a harmless key is written as it is, so never log one that
// holds a credential.
package logx

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"
)

// Options configures a Logger. Service and Environment name the stream in Loki.
type Options struct {
	Service     string
	Environment string
	Version     string
	Pod         string

	// Level is the lowest level written to stdout; the intake never gets less than info. Default info.
	Level slog.Leveler
	// Stdout receives the JSON lines. Default os.Stdout.
	Stdout io.Writer
	// Stderr receives the logger's own trouble (the intake refusing entries), at most once a minute. Default os.Stderr.
	Stderr io.Writer

	// IntakeURL is LOKI_URL. Empty, or an environment the intake doesn't know, posts nothing.
	IntakeURL string
	// QueueSize bounds the entries waiting to be posted. Default 2048.
	QueueSize int
	// Workers is how many posts run at once. Default 2.
	Workers int
	// Timeout bounds one try of a post. Default 5s.
	Timeout time.Duration

	// retryWaits replaces the pauses between tries, for tests.
	retryWaits []time.Duration
}

// Logger is a *slog.Logger with the intake behind it.
type Logger struct {
	*slog.Logger
	intake *intake
}

// New builds the logger. Call Close before the process exits so the queued entries are posted.
func New(o Options) *Logger {
	if o.Level == nil {
		o.Level = slog.LevelInfo
	}
	if o.Stdout == nil {
		o.Stdout = os.Stdout
	}
	if o.Stderr == nil {
		o.Stderr = os.Stderr
	}
	base := []slog.Attr{slog.String("service", o.Service)}
	if o.Version != "" {
		base = append(base, slog.String("version", o.Version))
	}
	out := slog.NewJSONHandler(o.Stdout, &slog.HandlerOptions{Level: o.Level, ReplaceAttr: redactAttr}).WithAttrs(base)

	var in *intake
	if o.IntakeURL != "" && knownEnvironment(o.Environment) {
		in = newIntake(o)
	}
	h := &handler{out: out, in: in, level: o.Level}
	return &Logger{Logger: slog.New(h), intake: in}
}

// Close posts what is queued, waiting until ctx ends; then it stops the posts in flight and the waits between tries,
// and counts what is left as dropped. Records logged after Close reach stdout only.
func (l *Logger) Close(ctx context.Context) error {
	if l.intake == nil {
		return nil
	}
	return l.intake.close(ctx)
}

// Dropped is how many entries never reached the intake: the queue was full, every try failed (or a 4xx refused it),
// or Close's context ended first.
func (l *Logger) Dropped() uint64 {
	if l.intake == nil {
		return 0
	}
	return l.intake.dropped.Load()
}

// ParseLevel reads LOG_LEVEL's values: debug, info, warn, error.
func ParseLevel(s string) (slog.Level, error) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo, fmt.Errorf("log level %q: use debug, info, warn or error", s)
	}
	return l, nil
}

func knownEnvironment(env string) bool {
	switch env {
	case "development", "staging", "production":
		return true
	}
	return false
}

// severity maps a level onto the intake's three; ok is false below info.
func severity(l slog.Level) (string, bool) {
	switch {
	case l >= slog.LevelError:
		return "error", true
	case l >= slog.LevelWarn:
		return "warning", true
	case l >= slog.LevelInfo:
		return "info", true
	}
	return "", false
}

var secretWords = []string{
	"password", "passwd", "secret", "token", "ticket", "authorization", "cookie",
	"apikey", "api_key", "private_key", "privatekey", "credential", "sdp", "candidate",
}

// Redacted is what a secret-looking key's value becomes.
const Redacted = "[redacted]"

// IsSecretKey says whether a key's value is never logged. It errs towards redacting: `token_count` is redacted too.
func IsSecretKey(key string) bool {
	k := strings.ToLower(key)
	for _, w := range secretWords {
		if strings.Contains(k, w) {
			return true
		}
	}
	return false
}

// redactAttr is the stdout handler's ReplaceAttr. slog never passes it a group itself, only the group's members with
// the path to them, so a member of a group named like a secret is redacted through the path.
func redactAttr(groups []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() == slog.KindGroup {
		return a
	}
	if IsSecretKey(a.Key) {
		return slog.String(a.Key, Redacted)
	}
	for _, g := range groups {
		if IsSecretKey(g) {
			return slog.String(a.Key, Redacted)
		}
	}
	return a
}

// handler writes to stdout through out and builds the intake's metadata itself, so groups and attributes added
// with With and WithGroup reach both.
type handler struct {
	out    slog.Handler
	in     *intake
	level  slog.Leveler
	groups []string
	attrs  []slog.Attr // nested under the groups open when they were added
}

func (h *handler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.level.Level() }

func (h *handler) WithAttrs(as []slog.Attr) slog.Handler {
	c := *h
	c.out = h.out.WithAttrs(as)
	c.attrs = append(append([]slog.Attr{}, h.attrs...), nest(h.groups, as)...)
	return &c
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	c := *h
	c.out = h.out.WithGroup(name)
	c.groups = append(append([]string{}, h.groups...), name)
	return &c
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	err := h.out.Handle(ctx, r)
	if h.in == nil {
		return err
	}
	sev, ok := severity(r.Level)
	if !ok {
		return err
	}
	meta := map[string]any{}
	for _, a := range h.attrs {
		put(meta, a)
	}
	var own []slog.Attr
	r.Attrs(func(a slog.Attr) bool { own = append(own, a); return true })
	for _, a := range nest(h.groups, own) {
		put(meta, a)
	}
	meta["message"] = r.Message
	t := r.Time
	if t.IsZero() {
		t = time.Now()
	}
	meta["time"] = t.UTC().Format(time.RFC3339Nano)
	h.in.send(sev, meta)
	return err
}

// nest wraps attributes in the open groups, innermost last.
func nest(groups []string, as []slog.Attr) []slog.Attr {
	if len(groups) == 0 || len(as) == 0 {
		return as
	}
	args := make([]any, len(as))
	for i, a := range as {
		args[i] = a
	}
	g := slog.Group(groups[len(groups)-1], args...)
	return nest(groups[:len(groups)-1], []slog.Attr{g})
}

// put adds an attribute to m, merging a group into a map already there.
func put(m map[string]any, a slog.Attr) {
	if a.Key != "" && IsSecretKey(a.Key) {
		m[a.Key] = Redacted // a group too: everything under a secret's name is the secret
		return
	}
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		children := v.Group()
		if len(children) == 0 {
			return
		}
		if a.Key == "" { // an inline group
			for _, c := range children {
				put(m, c)
			}
			return
		}
		sub, ok := m[a.Key].(map[string]any)
		if !ok {
			sub = map[string]any{}
			m[a.Key] = sub
		}
		for _, c := range children {
			put(sub, c)
		}
		return
	}
	if a.Key == "" {
		return
	}
	m[a.Key] = plain(v)
}

func plain(v slog.Value) any {
	switch v.Kind() {
	case slog.KindString:
		return v.String()
	case slog.KindInt64:
		return v.Int64()
	case slog.KindUint64:
		return v.Uint64()
	case slog.KindFloat64:
		return v.Float64()
	case slog.KindBool:
		return v.Bool()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().UTC().Format(time.RFC3339Nano)
	}
	x := v.Any()
	switch t := x.(type) {
	case error:
		return t.Error()
	case json.Marshaler:
		return t
	case fmt.Stringer:
		return t.String()
	}
	if _, err := json.Marshal(x); err != nil {
		return fmt.Sprint(x)
	}
	return x
}
