// Package redisx opens the environment's one Redis as the service's own ACL user (plan section 19).
//
// Each service's user may only touch its prefix (`bridges:`, `experiments:`, `links:`, `webhooks:`,
// `entitlements:`), so the client sends nothing on connect beyond AUTH and SELECT: RESP2 (no HELLO), no client
// name and no CLIENT SETINFO. The user needs `+@connection` for PING and SELECT, and its own commands on its keys.
package redisx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ViaVeritasApp/gokit/config"
)

// Options is where and as whom to connect.
type Options struct {
	Host     string
	Port     int
	Username string
	Password string
	// DB is the database number. Default 0; experiments' app keys live in 10.
	DB int
	// PoolSize bounds the pod's connections. Default 10.
	PoolSize int
}

// OptionsFromEnv reads REDIS_HOST, REDIS_PORT, REDIS_USERNAME, REDIS_PASSWORD and REDIS_DB.
func OptionsFromEnv(l *config.Loader) Options {
	return Options{
		Host:     l.Required("REDIS_HOST"),
		Port:     l.Int("REDIS_PORT", 6379),
		Username: l.Required("REDIS_USERNAME"),
		Password: l.Required("REDIS_PASSWORD"),
		DB:       l.Int("REDIS_DB", 0),
		PoolSize: l.Int("REDIS_POOL_SIZE", 10),
	}
}

// WithDB is the same options on another database.
func (o Options) WithDB(db int) Options {
	o.DB = db
	return o
}

// Open makes the client. It connects lazily; Check is the readiness check.
func Open(o Options) *redis.Client {
	if o.Port <= 0 {
		o.Port = 6379
	}
	if o.PoolSize <= 0 {
		o.PoolSize = 10
	}
	return redis.NewClient(&redis.Options{
		Addr:            o.Host + ":" + strconv.Itoa(o.Port),
		Username:        o.Username,
		Password:        o.Password,
		DB:              o.DB,
		Protocol:        2,
		DisableIdentity: true,
		PoolSize:        o.PoolSize,
		DialTimeout:     5 * time.Second,
		ReadTimeout:     3 * time.Second,
		WriteTimeout:    3 * time.Second,
		PoolTimeout:     4 * time.Second,
	})
}

// Check is the readiness check: a PING within 2 s.
func Check(rdb redis.UniversalClient) func(context.Context) error {
	return func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		return rdb.Ping(ctx).Err()
	}
}

// OnceGuard claims an id once with SET NX, until a given time. It is the ticket verifier's ReplayGuard: the gateway
// uses it with the prefix `bridges:ticket:`.
type OnceGuard struct {
	Client redis.Cmdable
	Prefix string
}

// Claim answers true the first time id is claimed before until, and false after.
func (g OnceGuard) Claim(ctx context.Context, id string, until time.Time) (bool, error) {
	if id == "" {
		return false, errors.New("redisx: empty id")
	}
	ttl := time.Until(until)
	if ttl < time.Second {
		ttl = time.Second
	}
	err := g.Client.SetArgs(ctx, g.Prefix+id, 1, redis.SetArgs{Mode: "NX", TTL: ttl}).Err()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisx: claim: %w", err)
	}
	return true, nil
}
