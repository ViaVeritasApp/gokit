package app_test

import (
	"context"
	"net/http"
	"os"

	"github.com/ViaVeritasApp/gokit/app"
	"github.com/ViaVeritasApp/gokit/ch"
	"github.com/ViaVeritasApp/gokit/internalhttp"
	"github.com/ViaVeritasApp/gokit/pg"
	"github.com/ViaVeritasApp/gokit/redisx"
)

// The README's main, compiled with the tests so it stays true. It has no Output comment, so it never runs.
func Example() {
	a := app.New("links-edge")
	ctx := context.Background()

	db, err := pg.Open(ctx, pg.OptionsFromEnv(a.Config, a.Name))
	if err != nil {
		a.Log.Error("postgres", "err", err)
		os.Exit(1)
	}
	a.Health.Add("postgres", pg.Check(db))
	a.OnStop("postgres", func(context.Context) error { db.Close(); return nil })

	rdb := redisx.Open(redisx.OptionsFromEnv(a.Config))
	a.Health.Add("redis", redisx.Check(rdb))
	a.OnStop("redis", func(context.Context) error { return rdb.Close() })

	chc, err := ch.New(ch.OptionsFromEnv(a.Config))
	if err != nil {
		a.Log.Error("clickhouse", "err", err)
		os.Exit(1)
	}
	visits := ch.NewWriter(chc, ch.WriterOptions{Log: a.Log.Logger})
	a.Health.Add("clickhouse", chc.Ping)
	a.OnStop("visits", visits.Close)

	apiClient := internalhttp.ClientFromEnv(a.Config, "api", internalhttp.ClientOptions{})
	_ = apiClient

	a.Public(http.NotFoundHandler())
	a.Main()
}
