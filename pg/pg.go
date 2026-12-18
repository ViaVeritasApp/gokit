// Package pg opens the service's pgx pool on the environment's one PostgreSQL, with the service's own login
// (plan section 17).
//
// The settings match the API's pool: no TLS (traffic between nodes already crosses the WireGuard mesh), a 5 s connect
// timeout and idle connections closed after 30 s. POSTGRES_POOL_MAX is 5 per pod (decision 11), and the login itself
// allows 20 connections, so a service at four pods still fits.
package pg

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ViaVeritasApp/gokit/config"
)

// Options is where and how to connect.
type Options struct {
	Host     string
	Port     int
	Database string
	User     string
	Password string

	// PoolMax is the most connections the pod opens. Default 5.
	PoolMax int
	// StatementTimeout ends a query that runs longer. Default 15s.
	StatementTimeout time.Duration
	// ApplicationName shows in pg_stat_activity. Set it to the service's name.
	ApplicationName string
}

// OptionsFromEnv reads POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD,
// POSTGRES_POOL_MAX and POSTGRES_STATEMENT_TIMEOUT. Problems go to the loader.
func OptionsFromEnv(l *config.Loader, service string) Options {
	o := Options{
		Host:             l.Required("POSTGRES_HOST"),
		Port:             l.Int("POSTGRES_PORT", 5432),
		Database:         l.Required("POSTGRES_DB"),
		User:             l.Required("POSTGRES_USER"),
		Password:         l.Required("POSTGRES_PASSWORD"),
		PoolMax:          l.Int("POSTGRES_POOL_MAX", 5),
		StatementTimeout: l.Duration("POSTGRES_STATEMENT_TIMEOUT", 15*time.Second),
		ApplicationName:  service,
	}
	if o.PoolMax < 1 {
		l.Fail("POSTGRES_POOL_MAX", "must be at least 1")
	}
	return o
}

// Config builds the pool's configuration without connecting.
func Config(o Options) (*pgxpool.Config, error) {
	// Only sslmode comes from the string: everything else is set below, so no PG* variable of the process leaks in.
	cfg, err := pgxpool.ParseConfig("sslmode=disable connect_timeout=5")
	if err != nil {
		return nil, err
	}
	cc := cfg.ConnConfig
	cc.Host = o.Host
	if o.Port <= 0 {
		o.Port = 5432
	}
	cc.Port = uint16(o.Port)
	cc.Database = o.Database
	cc.User = o.User
	cc.Password = o.Password
	cc.TLSConfig = nil
	cc.Fallbacks = nil
	if cc.RuntimeParams == nil {
		cc.RuntimeParams = map[string]string{}
	}
	if o.ApplicationName != "" {
		cc.RuntimeParams["application_name"] = o.ApplicationName
	}
	if o.StatementTimeout <= 0 {
		o.StatementTimeout = 15 * time.Second
	}
	cc.RuntimeParams["statement_timeout"] = strconv.FormatInt(o.StatementTimeout.Milliseconds(), 10)

	if o.PoolMax <= 0 {
		o.PoolMax = 5
	}
	cfg.MaxConns = int32(o.PoolMax)
	cfg.MinConns = 0
	cfg.MaxConnIdleTime = 30 * time.Second
	cfg.MaxConnLifetime = time.Hour
	cfg.HealthCheckPeriod = 30 * time.Second
	return cfg, nil
}

// Open makes the pool. It connects lazily: a database that is down shows in Ping (the readiness check), not here.
func Open(ctx context.Context, o Options) (*pgxpool.Pool, error) {
	cfg, err := Config(o)
	if err != nil {
		return nil, fmt.Errorf("pg: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("pg: %w", err)
	}
	return pool, nil
}

// Check is the readiness check for a pool: a ping within 2 s.
func Check(pool *pgxpool.Pool) func(context.Context) error {
	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return pool.Ping(ctx)
	}
}
