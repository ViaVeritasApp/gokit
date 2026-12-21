package limit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestTake(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	for i := range 10 {
		if ok, _, err := Take(ctx, rdb, "bridges:checks:x", 10, time.Minute, 1); !ok || err != nil {
			t.Fatalf("take %d refused: %v", i+1, err)
		}
	}
	if ttl := mr.TTL("bridges:checks:x"); ttl != time.Minute {
		t.Errorf("ttl = %s", ttl)
	}
	mr.FastForward(20 * time.Second)
	ok, wait, err := Take(ctx, rdb, "bridges:checks:x", 10, time.Minute, 1)
	if ok || err != nil || wait != 40*time.Second {
		t.Errorf("the 11th: %v, wait %s, %v", ok, wait, err)
	}
	if got, _ := mr.Get("bridges:checks:x"); got != "10" {
		t.Errorf("a refusal counted: %s", got)
	}
	if ttl := mr.TTL("bridges:checks:x"); ttl != 40*time.Second {
		t.Errorf("a take moved the lapse: %s", ttl)
	}
	mr.FastForward(41 * time.Second)
	if ok, _, _ := Take(ctx, rdb, "bridges:checks:x", 10, time.Minute, 1); !ok {
		t.Error("refused after the count lapsed")
	}
}

func TestTakeByMany(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	if ok, _, _ := Take(ctx, rdb, "bytes", 100, time.Hour, 60); !ok {
		t.Fatal("refused 60 of 100")
	}
	if ok, _, _ := Take(ctx, rdb, "bytes", 100, time.Hour, 41); ok {
		t.Error("took 101 of 100")
	}
	if ok, _, _ := Take(ctx, rdb, "bytes", 100, time.Hour, 40); !ok {
		t.Error("refused exactly 100")
	}
	if got, _ := mr.Get("bytes"); got != "100" {
		t.Errorf("count = %s", got)
	}
}

func TestTakeWithoutTTLWaitsAMillisecond(t *testing.T) {
	mr, rdb := newRedis(t)
	_ = mr.Set("k", "5")
	ok, wait, err := Take(context.Background(), rdb, "k", 5, time.Minute, 1)
	if ok || err != nil || wait != time.Millisecond {
		t.Errorf("%v %s %v", ok, wait, err)
	}
}

func TestGiveBack(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	_, _, _ = Take(ctx, rdb, "streams", 4, time.Hour, 3)
	if err := GiveBack(ctx, rdb, "streams", 1); err != nil {
		t.Fatal(err)
	}
	if got, _ := mr.Get("streams"); got != "2" {
		t.Errorf("count = %s", got)
	}
	if err := GiveBack(ctx, rdb, "lapsed", 1); err != nil || mr.Exists("lapsed") {
		t.Errorf("giving back to a lapsed count wrote it: %v", err)
	}
}

func TestRedisDownIsAnError(t *testing.T) {
	mr, rdb := newRedis(t)
	mr.Close()
	if ok, _, err := Take(context.Background(), rdb, "k", 1, time.Minute, 1); ok || err == nil {
		t.Errorf("Take with Redis down = %v, %v", ok, err)
	}
}

func TestWindow(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	w := Window{Requests: 3, Per: time.Minute}
	for i := range 3 {
		if ok, _ := w.Allow(ctx, rdb, "throttle:open:t"); !ok {
			t.Fatalf("call %d refused", i+1)
		}
	}
	if spent, _ := w.Spent(ctx, rdb, "throttle:open:t"); !spent {
		t.Error("not spent after 3 of 3")
	}
	mr.FastForward(15 * time.Second)
	ok, wait := w.Allow(ctx, rdb, "throttle:open:t")
	if ok || wait != 45*time.Second {
		t.Errorf("the 4th: %v, wait %s", ok, wait)
	}
	if spent, wait := w.Spent(ctx, rdb, "throttle:open:t"); !spent || wait != 45*time.Second {
		t.Errorf("Spent = %v %s", spent, wait)
	}
	if got, _ := mr.Get("throttle:open:t"); got != "4" {
		t.Errorf("a refused call isn't counted: %s", got)
	}
	mr.FastForward(46 * time.Second)
	if ok, _ := w.Allow(ctx, rdb, "throttle:open:t"); !ok {
		t.Error("refused in a new window")
	}
}

func TestWindowSpentWithoutCounting(t *testing.T) {
	mr, rdb := newRedis(t)
	ctx := context.Background()
	w := Window{Requests: 2, Per: time.Minute}
	if spent, _ := w.Spent(ctx, rdb, "k"); spent || mr.Exists("k") {
		t.Error("Spent counted or answered spent on nothing")
	}
	_, _ = w.Allow(ctx, rdb, "k")
	if spent, _ := w.Spent(ctx, rdb, "k"); spent {
		t.Error("spent after 1 of 2")
	}
	_ = mr.Set("no-ttl", "9")
	if spent, wait := w.Spent(ctx, rdb, "no-ttl"); !spent || wait != 0 {
		t.Errorf("a count without a ttl: %v %s", spent, wait)
	}
}

func TestWindowFailsOpen(t *testing.T) {
	mr, rdb := newRedis(t)
	mr.Close()
	w := Window{Requests: 0, Per: time.Minute}
	if ok, _ := w.Allow(context.Background(), rdb, "k"); !ok {
		t.Error("refused with Redis down")
	}
	if spent, _ := w.Spent(context.Background(), rdb, "k"); spent {
		t.Error("spent with Redis down")
	}
}

// experiments-edge's daily allowance: a batch taken whole, refused whole, and given back when the bytes refuse it.
func TestTakeAndGiveBackABatch(t *testing.T) {
	server, rdb := newRedis(t)
	ctx := context.Background()
	if ok, _, err := Take(ctx, rdb, "k", 10, time.Hour, 7); !ok || err != nil {
		t.Fatal("the first take", err)
	}
	if ok, _, _ := Take(ctx, rdb, "k", 10, time.Hour, 4); ok {
		t.Error("a take past the ceiling")
	}
	if ttl := server.TTL("k"); ttl != time.Hour {
		t.Errorf("ttl %s", ttl)
	}
	if err := GiveBack(ctx, rdb, "k", 7); err != nil {
		t.Fatal(err)
	}
	if got, _ := server.Get("k"); got != "0" {
		t.Errorf("after giving back: %s", got)
	}
	if err := GiveBack(ctx, rdb, "gone", 3); err != nil || server.Exists("gone") {
		t.Error("giving back to a lapsed count made one")
	}
}
