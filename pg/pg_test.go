package pg

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ViaVeritasApp/gokit/config"
)

func TestOptionsFromEnv(t *testing.T) {
	l := config.FromMap(map[string]string{
		"POSTGRES_HOST": "postgresql", "POSTGRES_DB": "viaveritas", "POSTGRES_USER": "links_edge",
		"POSTGRES_PASSWORD": "pw", "POSTGRES_POOL_MAX": "5",
	})
	o := OptionsFromEnv(l, "links-edge")
	if err := l.Err(); err != nil {
		t.Fatal(err)
	}
	if o.Port != 5432 || o.PoolMax != 5 || o.StatementTimeout != 15*time.Second || o.ApplicationName != "links-edge" {
		t.Errorf("options = %+v", o)
	}

	l = config.FromMap(map[string]string{"POSTGRES_POOL_MAX": "0"})
	OptionsFromEnv(l, "links-edge")
	err := l.Err()
	for _, want := range []string{"POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_POOL_MAX"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v lacks %s", err, want)
		}
	}
}

func TestConfigIgnoresPGEnvironment(t *testing.T) {
	t.Setenv("PGHOST", "elsewhere")
	t.Setenv("PGPASSWORD", "leaked")
	t.Setenv("PGSSLMODE", "require")
	cfg, err := Config(Options{
		Host: "postgresql", Port: 5432, Database: "viaveritas", User: "bridge_ingest", Password: "pw",
		PoolMax: 5, StatementTimeout: 3 * time.Second, ApplicationName: "bridge-ingest",
	})
	if err != nil {
		t.Fatal(err)
	}
	cc := cfg.ConnConfig
	if cc.Host != "postgresql" || cc.Password != "pw" || cc.TLSConfig != nil || len(cc.Fallbacks) != 0 {
		t.Errorf("conn config = host %s, tls %v, fallbacks %d", cc.Host, cc.TLSConfig != nil, len(cc.Fallbacks))
	}
	if cc.RuntimeParams["statement_timeout"] != "3000" || cc.RuntimeParams["application_name"] != "bridge-ingest" {
		t.Errorf("runtime params = %v", cc.RuntimeParams)
	}
	if cfg.MaxConns != 5 || cfg.MinConns != 0 {
		t.Errorf("pool = %d..%d", cfg.MinConns, cfg.MaxConns)
	}
}

func TestOpenIsLazy(t *testing.T) {
	pool, err := Open(context.Background(), Options{Host: "127.0.0.1", Port: 1, Database: "x", User: "x", Password: "x"})
	if err != nil {
		t.Fatalf("Open connected eagerly: %v", err)
	}
	defer pool.Close()
	if err := Check(pool)(context.Background()); err == nil {
		t.Error("Check passed with nothing listening")
	}
}
