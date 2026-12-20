package ticket

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

var now = time.Unix(1_800_000_000, 0)

type memGuard struct {
	mu   sync.Mutex
	seen map[string]bool
}

func (g *memGuard) Claim(_ context.Context, jti string, _ time.Time) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.seen == nil {
		g.seen = map[string]bool{}
	}
	if g.seen[jti] {
		return false, nil
	}
	g.seen[jti] = true
	return true, nil
}

func keyPair(t *testing.T) (ed25519.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return pub, priv
}

func claims() Claims {
	return Claims{
		Issuer: "api", Audience: Audience{"bridge-gateway"}, Subject: "u-1", Organization: "o-1", Bridge: "b-1",
		Session: "s-1", Kind: "terminal", Params: json.RawMessage(`{"cols":80}`), Name: "Ada Member", Email: "ada@example.org",
		P2P: true, Record: true, Op: OpOpen,
		IssuedAt: now.Unix(), ExpiresAt: now.Add(60 * time.Second).Unix(), ID: "j-1",
	}
}

func verifier(pub ed25519.PublicKey) *Verifier {
	return &Verifier{
		Keys: Keys{"development-20261218": pub}, Issuer: "api", Audience: "bridge-gateway",
		Replay: &memGuard{}, Now: func() time.Time { return now.Add(10 * time.Second) },
	}
}

func TestVerifyAcceptsAGoodTicketOnce(t *testing.T) {
	pub, priv := keyPair(t)
	v := verifier(pub)
	tok, err := Sign(priv, "development-20261218", claims())
	if err != nil {
		t.Fatal(err)
	}
	c, err := v.Verify(context.Background(), tok)
	if err != nil {
		t.Fatalf("Verify = %v", err)
	}
	if c.Subject != "u-1" || c.Bridge != "b-1" || c.Session != "s-1" || c.Kind != "terminal" || string(c.Params) != `{"cols":80}` ||
		c.Name != "Ada Member" || c.Email != "ada@example.org" || !c.P2P || !c.Record || c.Op != OpOpen {
		t.Errorf("claims = %+v", c)
	}
	if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrReplayed) {
		t.Errorf("second use = %v, want ErrReplayed", err)
	}
}

func TestVerifyRefuses(t *testing.T) {
	pub, priv := keyPair(t)
	_, otherPriv := keyPair(t)
	sign := func(mut func(*Claims)) string {
		c := claims()
		c.ID = "j-" + strings.ReplaceAll(t.Name(), "/", "-") + time.Now().String()
		if mut != nil {
			mut(&c)
		}
		tok, err := Sign(priv, "development-20261218", c)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	withHeader := func(h string, c Claims) string {
		body, _ := json.Marshal(c)
		s := base64.RawURLEncoding.EncodeToString([]byte(h)) + "." + base64.RawURLEncoding.EncodeToString(body)
		return s + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte(s)))
	}
	good := sign(nil)
	parts := strings.Split(good, ".")
	otherSigned, _ := Sign(otherPriv, "development-20261218", claims())

	cases := []struct {
		name  string
		token string
		want  error
	}{
		{"empty", "", ErrMalformed},
		{"two parts", parts[0] + "." + parts[1], ErrMalformed},
		{"padding", parts[0] + "=." + parts[1] + "." + parts[2], ErrMalformed},
		{"too long", strings.Repeat("a", MaxTokenSize+1), ErrMalformed},
		{"alg none", withHeader(`{"alg":"none","kid":"development-20261218"}`, claims()), ErrAlgorithm},
		{"alg HS256", withHeader(`{"alg":"HS256","kid":"development-20261218"}`, claims()), ErrAlgorithm},
		{"alg lowercase", withHeader(`{"alg":"eddsa","kid":"development-20261218"}`, claims()), ErrAlgorithm},
		{"crit header", withHeader(`{"alg":"EdDSA","kid":"development-20261218","crit":["exp"]}`, claims()), ErrMalformed},
		{"no kid", withHeader(`{"alg":"EdDSA"}`, claims()), ErrUnknownKey},
		{"unknown kid", withHeader(`{"alg":"EdDSA","kid":"production-20261218"}`, claims()), ErrUnknownKey},
		{"other key", otherSigned, ErrSignature},
		{"tampered claims", parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"api"}`)) + "." + parts[2], ErrSignature},
		{"no signature", parts[0] + "." + parts[1] + ".", ErrSignature},
		{"wrong issuer", sign(func(c *Claims) { c.Issuer = "portal" }), ErrIssuer},
		{"wrong audience", sign(func(c *Claims) { c.Audience = Audience{"links-edge"} }), ErrAudience},
		{"expired", sign(func(c *Claims) {
			c.IssuedAt = now.Add(-2 * time.Minute).Unix()
			c.ExpiresAt = now.Add(-time.Minute).Unix()
		}), ErrExpired},
		{"issued in the future", sign(func(c *Claims) {
			c.IssuedAt = now.Add(time.Minute).Unix()
			c.ExpiresAt = now.Add(90 * time.Second).Unix()
		}), ErrNotYetValid},
		{"not before", sign(func(c *Claims) { c.NotBefore = now.Add(time.Minute).Unix() }), ErrNotYetValid},
		{"lives too long", sign(func(c *Claims) { c.ExpiresAt = now.Add(time.Hour).Unix() }), ErrLifetime},
		{"no session", sign(func(c *Claims) { c.Session = "" }), ErrClaims},
		{"no bridge", sign(func(c *Claims) { c.Bridge = "" }), ErrClaims},
		{"no jti", sign(func(c *Claims) { c.ID = "" }), ErrClaims},
		{"no user", sign(func(c *Claims) { c.Subject = "" }), ErrClaims},
		{"no op", sign(func(c *Claims) { c.Op = "" }), ErrClaims},
		{"another op", sign(func(c *Claims) { c.Op = "close" }), ErrClaims},
		{"op in capitals", sign(func(c *Claims) { c.Op = "OPEN" }), ErrClaims},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := verifier(pub).Verify(context.Background(), tc.token)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Verify = %v, want %v", err, tc.want)
			}
			if err != nil && tc.token != "" && strings.Contains(err.Error(), tc.token) {
				t.Error("the error quotes the ticket")
			}
		})
	}
}

func TestRefusesWithoutAReplayGuard(t *testing.T) {
	pub, priv := keyPair(t)
	v := verifier(pub)
	v.Replay = nil
	tok, _ := Sign(priv, "development-20261218", claims())
	if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ErrNoGuard) {
		t.Errorf("Verify without a guard = %v", err)
	}
}

func TestRefusesDuplicateKeys(t *testing.T) {
	pub, priv := keyPair(t)
	for _, body := range []string{
		`{"iss":"api","aud":"bridge-gateway","sub":"u","org":"o-1","ORG":"o-2","bridge":"b","session":"s","kind":"k","iat":1800000000,"exp":1800000060,"jti":"j"}`,
		`{"iss":"api","aud":"bridge-gateway","sub":"u","org":"o-1","org":"o-2","bridge":"b","session":"s","kind":"k","iat":1800000000,"exp":1800000060,"jti":"j"}`,
	} {
		s := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"EdDSA","kid":"development-20261218"}`)) + "." +
			base64.RawURLEncoding.EncodeToString([]byte(body))
		tok := s + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte(s)))
		if _, err := verifier(pub).Verify(context.Background(), tok); !errors.Is(err, ErrMalformed) {
			t.Errorf("duplicate key = %v", err)
		}
	}
	s := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"EdDSA","ALG":"none","kid":"development-20261218"}`)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(`{}`))
	tok := s + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(priv, []byte(s)))
	if _, err := verifier(pub).Verify(context.Background(), tok); !errors.Is(err, ErrMalformed) {
		t.Errorf("duplicate header key = %v", err)
	}
}

func TestAudienceList(t *testing.T) {
	pub, priv := keyPair(t)
	c := claims()
	c.Audience = Audience{"other", "bridge-gateway"}
	tok, _ := Sign(priv, "development-20261218", c)
	if _, err := verifier(pub).Verify(context.Background(), tok); err != nil {
		t.Errorf("aud list = %v", err)
	}
}

func TestParseKeysRotation(t *testing.T) {
	pubA, privA := keyPair(t)
	pubB, _ := keyPair(t)
	der, err := x509.MarshalPKIXPublicKey(pubA) // what `openssl pkey -pubout -outform DER` writes
	if err != nil {
		t.Fatal(err)
	}
	s := "development-20261218 " + base64.StdEncoding.EncodeToString(der) +
		", development-20270101 " + base64.StdEncoding.EncodeToString(pubB)
	keys, err := ParseKeys(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || !keys["development-20261218"].Equal(pubA) || !keys["development-20270101"].Equal(pubB) {
		t.Fatalf("keys = %v", keys)
	}
	v := verifier(pubA)
	v.Keys = keys
	tok, _ := Sign(privA, "development-20261218", claims())
	if _, err := v.Verify(context.Background(), tok); err != nil {
		t.Errorf("Verify with parsed keys = %v", err)
	}
}

func TestParseKeysRefuses(t *testing.T) {
	pub, _ := keyPair(t)
	enc := base64.StdEncoding.EncodeToString(pub)
	for _, s := range []string{"", " , ", "onlykid", "kid not-base64!", "kid " + base64.StdEncoding.EncodeToString([]byte("short")), "a " + enc + ",a " + enc} {
		if _, err := ParseKeys(s); err == nil {
			t.Errorf("ParseKeys(%q) accepted", s)
		}
	}
}

// A ticket Node's crypto signed (`sign(null, data, key)`) with a key from `generateKeyPairSync('ed25519')`, its public
// half as `openssl pkey -pubout -outform DER | base64` writes it: the API's signer and step 21b's key format. Its claims
// are in the order the API writes them: iss, aud, sub, org, bridge, session, kind, params, name, email, p2p, record, op,
// iat, exp, jti. The private key was thrown away.
const (
	nodeKeys   = "test-20261220 MCowBQYDK2VwAyEA8n0ZAfZu166lfIJyZRS9G4Fu0R3OSn0+6WS2vHM0Nyo="
	nodeTicket = "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCIsImtpZCI6InRlc3QtMjAyNjEyMjAifQ.eyJpc3MiOiJhcGkiLCJhdWQiOiJicmlkZ2UtZ2F0ZXdheSIsInN1YiI6InUtMSIsIm9yZyI6Im8tMSIsImJyaWRnZSI6ImItMSIsInNlc3Npb24iOiJzLTEiLCJraW5kIjoidGVybWluYWwiLCJwYXJhbXMiOnsiY29scyI6ODB9LCJuYW1lIjoiQWRhIE1lbWJlciIsImVtYWlsIjoiYWRhQGV4YW1wbGUub3JnIiwicDJwIjp0cnVlLCJyZWNvcmQiOnRydWUsIm9wIjoib3BlbiIsImlhdCI6MTgwMDAwMDAwMCwiZXhwIjoxODAwMDAwMDYwLCJqdGkiOiJqLW5vZGUtMiJ9.XYjGbuEWr3mS9IHb5oe7UmUe5AxezcpvSORakj-zEqMh4c5CO8R_4Dq71UERgEOGxKH1M0J0L2ICy59aEnp1BQ"

	// v0.1.0's ticket, signed the same way before tickets had an op: v0.2.0 refuses it.
	nodeKeysV1   = "test-20261218 MCowBQYDK2VwAyEAQBhBQJpI1oH5qZHx+Z73eufFLYKDXUUhfJ3/Sx6i63c="
	nodeTicketV1 = "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCIsImtpZCI6InRlc3QtMjAyNjEyMTgifQ.eyJpc3MiOiJhcGkiLCJhdWQiOiJicmlkZ2UtZ2F0ZXdheSIsInN1YiI6InUtMSIsIm9yZyI6Im8tMSIsImJyaWRnZSI6ImItMSIsInNlc3Npb24iOiJzLTEiLCJraW5kIjoidGVybWluYWwiLCJwYXJhbXMiOnsiY29scyI6ODB9LCJpYXQiOjE4MDAwMDAwMDAsImV4cCI6MTgwMDAwMDA2MCwianRpIjoiai1ub2RlLTEifQ.6EbpVPaTYv1ys_HEalZYvu-8b8UYoJ_I5sD--vZKITgcAifLVvxXVXNvhBIwOOe_oLAHBl5rDmKJM8kN-E_jBw"
)

func nodeVerifier(t *testing.T, keys string) *Verifier {
	t.Helper()
	parsed, err := ParseKeys(keys)
	if err != nil {
		t.Fatal(err)
	}
	return &Verifier{Keys: parsed, Issuer: "api", Audience: "bridge-gateway", AllowReplay: true, Now: func() time.Time { return now.Add(30 * time.Second) }}
}

func TestVerifiesWhatNodeSigns(t *testing.T) {
	c, err := nodeVerifier(t, nodeKeys).Verify(context.Background(), nodeTicket)
	if err != nil {
		t.Fatalf("Verify = %v", err)
	}
	want := Claims{
		Issuer: "api", Audience: Audience{"bridge-gateway"}, Subject: "u-1", Organization: "o-1", Bridge: "b-1", Session: "s-1",
		Kind: "terminal", Params: json.RawMessage(`{"cols":80}`), Name: "Ada Member", Email: "ada@example.org", P2P: true,
		Record: true, Op: OpOpen, IssuedAt: 1_800_000_000, ExpiresAt: 1_800_000_060, ID: "j-node-2",
	}
	got, _ := json.Marshal(c)
	if expected, _ := json.Marshal(want); string(got) != string(expected) {
		t.Errorf("claims = %s, want %s", got, expected)
	}
}

func TestRefusesATicketWithoutOp(t *testing.T) {
	if _, err := nodeVerifier(t, nodeKeysV1).Verify(context.Background(), nodeTicketV1); !errors.Is(err, ErrClaims) {
		t.Errorf("a v0.1.0 ticket = %v, want ErrClaims", err)
	}
}
