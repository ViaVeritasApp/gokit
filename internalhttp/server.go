// Package internalhttp is the services' internal HTTP on port 8081 (plan section 5d).
//
// Every call carries `Authorization: Bearer <token>`, one random token per caller and callee pair. The caller holds
// it as `<CALLEE>_TOKEN` and the callee as `CALLER_TOKEN_<CALLER>` (bridge-gateway → BRIDGE_GATEWAY), both in Vault.
// The callee compares in constant time, learns who called, and refuses every call when it has no token at all.
package internalhttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"

	"github.com/ViaVeritasApp/gokit/config"
)

// Callers holds the tokens a callee accepts, as SHA-256 digests by caller name.
type Callers struct {
	digests map[string][32]byte
}

// NewCallers builds Callers from caller → token; an empty token is left out.
func NewCallers(tokens map[string]string) *Callers {
	c := &Callers{digests: map[string][32]byte{}}
	for name, tok := range tokens {
		if tok != "" {
			c.digests[name] = sha256.Sum256([]byte(tok))
		}
	}
	return c
}

// CallersFromEnv reads CALLER_TOKEN_<CALLER> for each caller the service expects. A missing token is left out, so
// that caller is refused; with none at all, every call is.
func CallersFromEnv(l *config.Loader, callers ...string) *Callers {
	tokens := map[string]string{}
	for _, name := range callers {
		tokens[name] = l.String("CALLER_TOKEN_"+config.EnvName(name), "")
	}
	return NewCallers(tokens)
}

// Names lists the callers that have a token.
func (c *Callers) Names() []string {
	out := make([]string, 0, len(c.digests))
	for n := range c.digests {
		out = append(out, n)
	}
	return out
}

type callerKey struct{}

// Caller is the name of who made the request, set by Middleware.
func Caller(ctx context.Context) string {
	s, _ := ctx.Value(callerKey{}).(string)
	return s
}

// Identify returns the caller a bearer token belongs to. It compares against every token, so how long it takes says
// nothing about which one came close.
func (c *Callers) Identify(token string) (string, bool) {
	if token == "" || len(c.digests) == 0 {
		return "", false
	}
	got := sha256.Sum256([]byte(token))
	found := ""
	for name, want := range c.digests {
		if subtle.ConstantTimeCompare(got[:], want[:]) == 1 {
			found = name
		}
	}
	return found, found != ""
}

// Middleware refuses a request without a known caller's token, with 401, and otherwise passes it on with the
// caller's name in its context.
func (c *Callers) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name, ok := c.Identify(bearer(r))
		if !ok {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerKey{}, name)))
	})
}

// Only lets through the named callers, with 403 for the rest. It goes inside Middleware, on a route only some
// callers may use (the API's revocations on the gateway, say).
func Only(next http.Handler, callers ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		who := Caller(r.Context())
		for _, c := range callers {
			if who == c {
				next.ServeHTTP(w, r)
				return
			}
		}
		http.Error(w, "forbidden", http.StatusForbidden)
	})
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const prefix = "bearer "
	if len(h) <= len(prefix) || !strings.EqualFold(h[:len(prefix)], prefix) {
		return ""
	}
	return strings.TrimSpace(h[len(prefix):])
}
