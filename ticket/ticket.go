// Package ticket verifies the tickets the API signs for a member's relayed session (plan section 5a).
//
// A ticket is a compact JWT signed with Ed25519:
//
//	header  {"alg":"EdDSA","typ":"JWT","kid":"<kid>"}
//	claims  {"iss":"api","aud":"bridge-gateway","sub":"<user id>","org":"<organization id>","bridge":"<bridge id>",
//	         "session":"<session id>","kind":"terminal|exec|logs","params":{…},"name":"…","email":"…","p2p":true,
//	         "record":true,"op":"open|join","iat":…,"exp":…,"jti":"<random id>"}
//
// The three parts are base64url without padding. The API holds the private key (Vault `api/<env>`, TICKET_KID and
// TICKET_SIGNING_KEY); the gateway holds the public keys (TICKET_PUBLIC_KEYS, `<kid> <base64 key>` pairs separated by
// commas, two of them during a rotation).
//
// Verify accepts EdDSA only and rejects every other alg, `none` included, before looking at the signature. It checks
// iss, aud, exp, iat and nbf, refuses a ticket meant to live longer than MaxLifetime, requires every binding claim
// (op among them, OpOpen or OpJoin), and claims the jti once through a ReplayGuard so a ticket can't be used twice. Its errors never quote the ticket.
package ticket

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// The ways a ticket is refused. Verify wraps one of them; compare with errors.Is.
var (
	ErrMalformed   = errors.New("ticket: malformed")
	ErrAlgorithm   = errors.New("ticket: algorithm not allowed")
	ErrUnknownKey  = errors.New("ticket: unknown key id")
	ErrSignature   = errors.New("ticket: bad signature")
	ErrIssuer      = errors.New("ticket: wrong issuer")
	ErrAudience    = errors.New("ticket: wrong audience")
	ErrExpired     = errors.New("ticket: expired")
	ErrNotYetValid = errors.New("ticket: not valid yet")
	ErrLifetime    = errors.New("ticket: lifetime too long")
	ErrClaims      = errors.New("ticket: a required claim is missing")
	ErrReplayed    = errors.New("ticket: already used")
	ErrNoGuard     = errors.New("ticket: the verifier has no replay guard")
)

// MaxTokenSize bounds what Verify reads; a ticket is a few hundred bytes.
const MaxTokenSize = 4096

// Algorithm is the only alg a ticket may carry.
const Algorithm = "EdDSA"

// Claims is what a ticket says.
type Claims struct {
	Issuer       string          `json:"iss"`
	Audience     Audience        `json:"aud"`
	Subject      string          `json:"sub"` // the member's user id
	Organization string          `json:"org"`
	Bridge       string          `json:"bridge"`
	Session      string          `json:"session"`
	Kind         string          `json:"kind"`
	Params       json.RawMessage `json:"params,omitempty"`
	// Name and Email are the member's, as the bridge shows who opened the session; either may be left out.
	Name  string `json:"name,omitempty"`
	Email string `json:"email,omitempty"`
	// P2P: the browser may offer a data channel for the session. Record: the bridge records what it shows.
	P2P    bool `json:"p2p,omitempty"`
	Record bool `json:"record,omitempty"`
	// Op is OpOpen for the session's first connection and OpJoin for every one after it.
	Op        string `json:"op"`
	IssuedAt  int64  `json:"iat"`
	NotBefore int64  `json:"nbf,omitempty"`
	ExpiresAt int64  `json:"exp"`
	ID        string `json:"jti"`
}

// The two ops a ticket may carry.
const (
	OpOpen = "open"
	OpJoin = "join"
)

// Audience is a JWT aud: one string, or a list.
type Audience []string

// UnmarshalJSON reads both forms of aud.
func (a *Audience) UnmarshalJSON(b []byte) error {
	var one string
	if err := json.Unmarshal(b, &one); err == nil {
		*a = Audience{one}
		return nil
	}
	var many []string
	if err := json.Unmarshal(b, &many); err != nil {
		return err
	}
	*a = many
	return nil
}

// MarshalJSON writes one audience as a string.
func (a Audience) MarshalJSON() ([]byte, error) {
	if len(a) == 1 {
		return json.Marshal(a[0])
	}
	return json.Marshal([]string(a))
}

// Has says whether aud names want.
func (a Audience) Has(want string) bool {
	for _, x := range a {
		if x == want {
			return true
		}
	}
	return false
}

// Keys maps a kid to its public key.
type Keys map[string]ed25519.PublicKey

// ParseKeys reads TICKET_PUBLIC_KEYS: `<kid> <base64 key>` pairs separated by commas. A key is the DER
// SubjectPublicKeyInfo `openssl pkey -pubout -outform DER` writes, or the raw 32 bytes, in standard base64.
func ParseKeys(s string) (Keys, error) {
	keys := Keys{}
	for _, pair := range strings.Split(s, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		fields := strings.Fields(pair)
		if len(fields) != 2 {
			return nil, fmt.Errorf("ticket keys: %q is not `<kid> <base64 key>`", firstWord(pair))
		}
		kid, enc := fields[0], fields[1]
		der, err := base64.StdEncoding.DecodeString(enc)
		if err != nil {
			return nil, fmt.Errorf("ticket keys: %s: not base64", kid)
		}
		var pub ed25519.PublicKey
		if len(der) == ed25519.PublicKeySize {
			pub = ed25519.PublicKey(der)
		} else {
			k, err := x509.ParsePKIXPublicKey(der)
			if err != nil {
				return nil, fmt.Errorf("ticket keys: %s: not a public key", kid)
			}
			var ok bool
			if pub, ok = k.(ed25519.PublicKey); !ok {
				return nil, fmt.Errorf("ticket keys: %s: not an Ed25519 key", kid)
			}
		}
		if _, dup := keys[kid]; dup {
			return nil, fmt.Errorf("ticket keys: %s listed twice", kid)
		}
		keys[kid] = pub
	}
	if len(keys) == 0 {
		return nil, errors.New("ticket keys: none given")
	}
	return keys, nil
}

func firstWord(s string) string {
	if f := strings.Fields(s); len(f) > 0 {
		return f[0]
	}
	return ""
}

// ReplayGuard claims a jti once. Claim answers false when it was claimed before; until is when the claim may be
// forgotten. redisx.OnceGuard is the Redis one.
type ReplayGuard interface {
	Claim(ctx context.Context, jti string, until time.Time) (bool, error)
}

// Verifier checks tickets.
type Verifier struct {
	Keys     Keys
	Issuer   string // "api"
	Audience string // "bridge-gateway"
	// MaxLifetime refuses a ticket whose exp is further than this from its iat. Default 60s.
	MaxLifetime time.Duration
	// Leeway allows for clocks that differ a little. Default 5s.
	Leeway time.Duration
	// Replay claims every jti once. Verify refuses every ticket without it, unless AllowReplay is set.
	Replay ReplayGuard
	// AllowReplay lets a Verifier without Replay accept a ticket more than once. Tests only.
	AllowReplay bool
	// Now is the clock, for tests. Default time.Now.
	Now func() time.Time
}

type header struct {
	Alg  string          `json:"alg"`
	Typ  string          `json:"typ"`
	Kid  string          `json:"kid"`
	Crit json.RawMessage `json:"crit,omitempty"`
}

// Verify checks a ticket and returns its claims.
func (v *Verifier) Verify(ctx context.Context, token string) (*Claims, error) {
	if v.Replay == nil && !v.AllowReplay {
		return nil, ErrNoGuard
	}
	if len(token) == 0 || len(token) > MaxTokenSize {
		return nil, ErrMalformed
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, ErrMalformed
	}
	rawHeader, err1 := decode(parts[0])
	rawClaims, err2 := decode(parts[1])
	sig, err3 := decode(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		return nil, ErrMalformed
	}

	var h header
	if err := strictUnmarshal(rawHeader, &h); err != nil {
		return nil, ErrMalformed
	}
	if h.Alg != Algorithm {
		return nil, ErrAlgorithm
	}
	if h.Typ != "" && h.Typ != "JWT" {
		return nil, ErrMalformed
	}
	if len(h.Crit) > 0 {
		return nil, ErrMalformed
	}
	key, ok := v.Keys[h.Kid]
	if !ok || h.Kid == "" {
		return nil, ErrUnknownKey
	}
	if len(sig) != ed25519.SignatureSize || !ed25519.Verify(key, []byte(parts[0]+"."+parts[1]), sig) {
		return nil, ErrSignature
	}

	var c Claims
	if err := strictUnmarshal(rawClaims, &c); err != nil {
		return nil, ErrMalformed
	}
	if err := v.check(&c); err != nil {
		return nil, err
	}
	if v.Replay != nil {
		first, err := v.Replay.Claim(ctx, c.ID, time.Unix(c.ExpiresAt, 0).Add(v.leeway()))
		if err != nil {
			return nil, fmt.Errorf("ticket: claiming its id: %w", err)
		}
		if !first {
			return nil, ErrReplayed
		}
	}
	return &c, nil
}

func (v *Verifier) leeway() time.Duration {
	if v.Leeway > 0 {
		return v.Leeway
	}
	return 5 * time.Second
}

func (v *Verifier) check(c *Claims) error {
	now := time.Now()
	if v.Now != nil {
		now = v.Now()
	}
	leeway := v.leeway()
	maxLife := v.MaxLifetime
	if maxLife <= 0 {
		maxLife = 60 * time.Second
	}
	if v.Issuer == "" || c.Issuer != v.Issuer {
		return ErrIssuer
	}
	if v.Audience == "" || !c.Audience.Has(v.Audience) {
		return ErrAudience
	}
	if c.Subject == "" || c.Organization == "" || c.Bridge == "" || c.Session == "" || c.Kind == "" || c.ID == "" ||
		c.IssuedAt == 0 || c.ExpiresAt == 0 || (c.Op != OpOpen && c.Op != OpJoin) {
		return ErrClaims
	}
	exp := time.Unix(c.ExpiresAt, 0)
	iat := time.Unix(c.IssuedAt, 0)
	if !now.Before(exp.Add(leeway)) {
		return ErrExpired
	}
	if iat.After(now.Add(leeway)) {
		return ErrNotYetValid
	}
	if c.NotBefore != 0 && time.Unix(c.NotBefore, 0).After(now.Add(leeway)) {
		return ErrNotYetValid
	}
	if exp.Sub(iat) > maxLife || exp.Before(iat) {
		return ErrLifetime
	}
	return nil
}

func decode(s string) ([]byte, error) {
	if strings.ContainsAny(s, "=+/") {
		return nil, ErrMalformed
	}
	return base64.RawURLEncoding.DecodeString(s)
}

// strictUnmarshal refuses trailing data, and a key given twice: Go's decoder takes the last one and matches names
// whatever their case, where Node's JSON.parse would read `{"org":"A","ORG":"B"}` as A.
func strictUnmarshal(b []byte, v any) error {
	if err := uniqueKeys(b); err != nil {
		return err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.More() {
		return ErrMalformed
	}
	return nil
}

func uniqueKeys(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return ErrMalformed
	}
	seen := map[string]bool{}
	for d.More() {
		t, err := d.Token()
		if err != nil {
			return ErrMalformed
		}
		k, ok := t.(string)
		if !ok {
			return ErrMalformed
		}
		folded := strings.ToLower(k)
		if seen[folded] {
			return ErrMalformed
		}
		seen[folded] = true
		var skip json.RawMessage
		if err := d.Decode(&skip); err != nil {
			return ErrMalformed
		}
	}
	return nil
}

// Sign makes a ticket. The API signs in Node; this exists for tests, here and in the services, and as the reference
// the API's signer is checked against.
func Sign(priv ed25519.PrivateKey, kid string, c Claims) (string, error) {
	h, err := json.Marshal(header{Alg: Algorithm, Typ: "JWT", Kid: kid})
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	signing := base64.RawURLEncoding.EncodeToString(h) + "." + base64.RawURLEncoding.EncodeToString(body)
	sig := ed25519.Sign(priv, []byte(signing))
	return signing + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}
