// Package limit is counts in Redis that every pod of a service shares.
//
// Take and GiveBack are the API's CacheManager.take and giveBack (src/services/cache/cache-manager.ts): a count that
// lapses a while after its first addition and is refused past a maximum. The keys are the API's, so either side reads
// the other's counts. A Window is a fixed window: the first call opens it, and calls past its size are refused until it
// ends.
package limit

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// take is the API's TAKE, answering the milliseconds left on the count instead of 0 when it refuses.
var take = redis.NewScript(`
if tonumber(redis.call('GET', KEYS[1]) or '0') + tonumber(ARGV[3]) > tonumber(ARGV[1]) then
  local left = redis.call('PTTL', KEYS[1])
  if left < 1 then left = 1 end
  return -left
end
redis.call('INCRBY', KEYS[1], ARGV[3])
if redis.call('TTL', KEYS[1]) < 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
return 1`)

var giveBack = redis.NewScript(`if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('DECRBY', KEYS[1], ARGV[1]) end return 0`)

// Take adds by to key's count unless it would pass max, the count lapsing ttl (whole seconds) after its first
// addition. When it refuses, wait is how long until the count lapses.
func Take(ctx context.Context, rdb redis.Scripter, key string, max int64, ttl time.Duration, by int64) (ok bool, wait time.Duration, err error) {
	n, err := take.Run(ctx, rdb, []string{key}, max, int64(ttl/time.Second), by).Int64()
	if err != nil {
		return false, 0, err
	}
	if n > 0 {
		return true, 0, nil
	}
	return false, time.Duration(-n) * time.Millisecond, nil
}

// GiveBack takes by back from key's count, if it hasn't lapsed.
func GiveBack(ctx context.Context, rdb redis.Scripter, key string, by int64) error {
	return giveBack.Run(ctx, rdb, []string{key}, by).Err()
}

// Window lets Requests calls through in each window of Per, which the first call opens.
type Window struct {
	Requests int64
	Per      time.Duration
}

// A fixed window: the first call opens it for Per milliseconds; answers the calls so far and what is left of it.
var windowScript = redis.NewScript(`
local n = redis.call('INCR', KEYS[1])
local left = redis.call('PTTL', KEYS[1])
if left < 0 then
  redis.call('PEXPIRE', KEYS[1], ARGV[1])
  left = tonumber(ARGV[1])
end
return {n, left}`)

// Allow counts a call on key; it answers false and how long to wait when the window is full. A window that can't be
// read lets the call through.
func (w Window) Allow(ctx context.Context, rdb redis.Scripter, key string) (bool, time.Duration) {
	result, err := windowScript.Run(ctx, rdb, []string{key}, w.Per.Milliseconds()).Int64Slice()
	if err != nil || len(result) != 2 {
		return true, 0
	}
	if result[0] <= w.Requests {
		return true, 0
	}
	return false, time.Duration(result[1]) * time.Millisecond
}

var spentScript = redis.NewScript(`
local n = tonumber(redis.call('GET', KEYS[1]) or '0')
return {n, redis.call('PTTL', KEYS[1])}`)

// Spent says, without counting a call, whether key's window is used up, and how long to wait when it is. A window
// that can't be read is not spent.
func (w Window) Spent(ctx context.Context, rdb redis.Scripter, key string) (bool, time.Duration) {
	result, err := spentScript.Run(ctx, rdb, []string{key}).Int64Slice()
	if err != nil || len(result) != 2 || result[0] < w.Requests {
		return false, 0
	}
	return true, time.Duration(max(result[1], 0)) * time.Millisecond
}
