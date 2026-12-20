package redisx

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/ViaVeritasApp/gokit/config"
	"github.com/ViaVeritasApp/gokit/ticket"
)

func open(t *testing.T) (*miniredis.Miniredis, Options) {
	t.Helper()
	m := miniredis.RunT(t)
	m.RequireUserAuth("bridge_gateway", "pw")
	port, _ := strconv.Atoi(m.Port())
	return m, Options{Host: m.Host(), Port: port, Username: "bridge_gateway", Password: "pw"}
}

func TestOptionsFromEnv(t *testing.T) {
	l := config.FromMap(map[string]string{"REDIS_HOST": "redis", "REDIS_USERNAME": "links_edge", "REDIS_PASSWORD": "pw"})
	o := OptionsFromEnv(l)
	if err := l.Err(); err != nil || o.Port != 6379 || o.DB != 0 || o.PoolSize != 10 {
		t.Errorf("options %+v, %v", o, err)
	}
	if o.WithDB(10).DB != 10 || o.DB != 0 {
		t.Error("WithDB changed the original")
	}
	l = config.FromMap(map[string]string{})
	OptionsFromEnv(l)
	for _, want := range []string{"REDIS_HOST", "REDIS_USERNAME", "REDIS_PASSWORD"} {
		if !strings.Contains(l.Err().Error(), want) {
			t.Errorf("error lacks %s", want)
		}
	}
}

func TestOpenAuthenticatesAsTheUser(t *testing.T) {
	_, o := open(t)
	rdb := Open(o)
	defer rdb.Close()
	if err := Check(rdb)(context.Background()); err != nil {
		t.Fatalf("Check = %v", err)
	}
	o.Password = "wrong"
	bad := Open(o)
	defer bad.Close()
	if err := Check(bad)(context.Background()); err == nil {
		t.Error("a wrong password passed")
	}
}

func TestOnceGuard(t *testing.T) {
	m, o := open(t)
	rdb := Open(o)
	defer rdb.Close()
	g := OnceGuard{Client: rdb, Prefix: "bridges:ticket:"}
	ctx := context.Background()

	first, err := g.Claim(ctx, "j-1", time.Now().Add(65*time.Second))
	if err != nil || !first {
		t.Fatalf("first claim = %v, %v", first, err)
	}
	again, err := g.Claim(ctx, "j-1", time.Now().Add(65*time.Second))
	if err != nil || again {
		t.Fatalf("second claim = %v, %v", again, err)
	}
	if ttl := m.TTL("bridges:ticket:j-1"); ttl <= 60*time.Second || ttl > 65*time.Second {
		t.Errorf("TTL = %v", ttl)
	}
	m.FastForward(66 * time.Second)
	if ok, _ := g.Claim(ctx, "j-1", time.Now().Add(time.Minute)); !ok {
		t.Error("the claim outlived its time")
	}
	if _, err := g.Claim(ctx, "", time.Now()); err == nil {
		t.Error("an empty id was claimed")
	}
}

func TestOnceGuardWithTicketVerifier(t *testing.T) {
	_, o := open(t)
	rdb := Open(o)
	defer rdb.Close()
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	now := time.Now()
	tok, err := ticket.Sign(priv, "k", ticket.Claims{
		Issuer: "api", Audience: ticket.Audience{"bridge-gateway"}, Subject: "u", Organization: "o", Bridge: "b",
		Session: "s", Kind: "logs", Op: ticket.OpOpen, IssuedAt: now.Unix(), ExpiresAt: now.Add(time.Minute).Unix(), ID: "j-9",
	})
	if err != nil {
		t.Fatal(err)
	}
	v := &ticket.Verifier{Keys: ticket.Keys{"k": pub}, Issuer: "api", Audience: "bridge-gateway",
		Replay: OnceGuard{Client: rdb, Prefix: "bridges:ticket:"}}
	if _, err := v.Verify(context.Background(), tok); err != nil {
		t.Fatalf("first use = %v", err)
	}
	if _, err := v.Verify(context.Background(), tok); !errors.Is(err, ticket.ErrReplayed) {
		t.Errorf("second use = %v", err)
	}
}
