# gokit

The shared plumbing of ViaVeritas's Go services (bridge-gateway, bridge-ingest, experiments-edge, links-edge,
webhook-dispatcher) and of opendns. It holds no secrets and no business rules: settings, connections to the shared
datastores, internal HTTP, ticket checks, logs, probes and shutdown, and the small pieces every service had a copy of:
counts in Redis, an in-memory cache, the minute's counters and the client's address.

```sh
go get github.com/ViaVeritasApp/gokit@v0.3.0
```

## Packages

| Package | What it does |
|---|---|
| `app` | Runs a service: common settings, logger, `/healthz` and `/readyz`, the public server (8080) and the internal one (8081), background workers, graceful shutdown with a hook for hijacked connections |
| `config` | Reads settings from the environment and reports every problem at once |
| `logx` | `log/slog` handler: JSON lines on stdout, and the same entries posted to the log intake (`LOKI_URL`) |
| `pg` | The pgx pool on the environment's PostgreSQL, as the service's own role |
| `ch` | ClickHouse over HTTP: `Insert` that waits for the write, `Writer` that batches, `Query` with bound parameters |
| `redisx` | The go-redis client as the service's own ACL user, and `OnceGuard` (claim an id once) |
| `internalhttp` | Internal HTTP between services: the callee's middleware checking pair tokens, the caller's client, and a forwarder that passes a caller's request on with the pair token |
| `ticket` | Checks the Ed25519 tickets the API signs for relayed sessions |
| `health` | Readiness checks behind `/readyz` |
| `limit` | Counts in Redis that every pod shares: the API's `take` and `giveBack`, and fixed windows |
| `ttlcache` | The API's `TtlCache`: entries that lapse, the oldest written going first when full |
| `counters` | Named counts logged once a minute as totals |
| `clientip` | The client's address from `X-Forwarded-For`, believed only from `TRUSTED_PROXIES` and loopback |

opendns only needs `logx`, which uses the standard library alone.

## A service's main

```go
func main() {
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
	a.OnStop("visits", visits.Close) // added last, so it runs first: the rows go out before anything closes

	apiClient := internalhttp.ClientFromEnv(a.Config, "api", internalhttp.ClientOptions{})

	a.Public(publicRoutes(db, rdb, visits, apiClient))
	a.Main() // reports every settings problem, runs until SIGTERM, exits 1 on failure
}
```

A service that is called by others adds `a.Internal(internalhttp.CallersFromEnv(a.Config, "api"), internalRoutes)`.
One that holds WebSockets ends them in `a.OnDrain` (see Shutdown). One that passes a caller's request to another pod
or service uses `client.Forwarder`, which puts its own pair token in place of the caller's `Authorization`;
`client.Authorize` sets the token on a request the client doesn't build.

Set the version at build time: `go build -ldflags "-X github.com/ViaVeritasApp/gokit/app.Version=$TAG"`.

## Settings

Every setting comes from Vault (`<service>/<env>`), synced into the pod's environment. The chart sets only `K8S_POD`,
from the pod's own name.

| Variable | Read by | Default |
|---|---|---|
| `ENVIRONMENT` | `app` | required: `development`, `staging` or `production` |
| `LOG_LEVEL` | `app` | `info` (`debug`, `info`, `warn`, `error`) |
| `LOKI_URL` | `app` | none, so nothing is posted (`http://logger.monitoring.svc.cluster.local:8080`) |
| `K8S_POD` | `app` | the hostname |
| `PORT`, `INTERNAL_PORT` | `app` | `8080`, `8081` |
| `SHUTDOWN_DRAIN`, `SHUTDOWN_TIMEOUT` | `app` | `5s`, `20s` |
| `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD` | `pg` | required |
| `POSTGRES_PORT`, `POSTGRES_POOL_MAX`, `POSTGRES_STATEMENT_TIMEOUT` | `pg` | `5432`, `5`, `15s` |
| `CLICKHOUSE_URL`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_USERNAME`, `CLICKHOUSE_PASSWORD` | `ch` | required |
| `REDIS_HOST`, `REDIS_USERNAME`, `REDIS_PASSWORD` | `redisx` | required |
| `REDIS_PORT`, `REDIS_DB`, `REDIS_POOL_SIZE` | `redisx` | `6379`, `0`, `10` |
| `<CALLEE>_TOKEN` | `internalhttp` client | required for each callee |
| `<CALLEE>_INTERNAL_URL` | `internalhttp` client | `http://<callee>:8081` |
| `CALLER_TOKEN_<CALLER>` | `internalhttp` callee | none, so that caller is refused |
| `TICKET_PUBLIC_KEYS` | the gateway, through `ticket.ParseKeys` | required there |

A name in a variable is the service's name in capitals with `-` turned into `_`: `bridge-gateway` becomes `BRIDGE_GATEWAY`.

## Contracts with the API

These are the formats the Node API must match. Change one on both sides in the same release.

### Internal calls

`Authorization: Bearer <token>`, one random token per caller and callee pair and environment. The caller holds it as
`<CALLEE>_TOKEN`, the callee as `CALLER_TOKEN_<CALLER>`. The callee compares SHA-256 digests in constant time against
every token it holds, answers 401 to anything else, and refuses everything when it holds none. Clients follow no
redirect, so the token never leaves for another address.

### Tickets

A compact JWT, each part base64url without padding:

- header: `{"alg":"EdDSA","typ":"JWT","kid":"<kid>"}`. Any other `alg` is refused before the signature is read,
  and so is a `crit` header;
- claims, in this order: `iss` `"api"`, `aud` `"bridge-gateway"`, `sub` (the user id), `org`, `bridge`, `session`,
  `kind`, `params` (the stream's params, an object, left out when empty), `name` and `email` (the member's, each left
  out when the member has none), `p2p` and `record` (booleans, as the stream opens), `op` (`"open"` for the session's
  first connection, `"join"` for each one after it), `iat`, `exp` (at most 60 s after `iat`), `jti`. `params`, `name`,
  `email`, `p2p` and `record` may be left out; the rest are required, and an `op` other than those two is refused. A
  ticket of v0.1.0, which had no `op`, is refused by v0.2.0;
- signature: Ed25519 over `<header>.<claims>`, as Node's `crypto.sign(null, data, key)` makes it.

A header or claims object with a key given twice, in any case (`"org"` and `"ORG"`), is refused: Go and Node would
read different values from it. The signer builds the claims object field by field and never copies keys from a
request into it.

`TICKET_PUBLIC_KEYS` is `<kid> <base64 key>` pairs separated by commas, the key as
`openssl pkey -pubout -outform DER | base64` writes it. During a rotation both keys are listed for a day. The gateway
claims each `jti` once with `redisx.OnceGuard` under `bridges:ticket:`, kept until the ticket expires; a `Verifier`
without a guard refuses every ticket.
`ticket/ticket_test.go` holds a ticket Node signed, which keeps the two sides in step.

### Logs

Each record is one JSON line on stdout (Alloy ships it to Loki with the pod's labels). From `info` up it is also
posted to `LOKI_URL`, one entry per POST, as the intake expects:

```json
{"service": "links-edge", "severity": "info|warning|error", "environment": "production",
 "metadata": {"message": "…", "time": "…", "pod": "…", "version": "…", "<attribute>": "…"}}
```

Posting never blocks: entries wait in a queue of 2048 and are dropped and counted when it is full. A post that can't
connect, times out (5 s) or gets a 5xx is tried again after 1 s and after 4 more, three tries in all; a 4xx is not tried
again. The entry counts as dropped only once its last try fails, and the worker holding it waits meanwhile, so memory
stays within the queue and the two workers. `Close` stops the tries and the waits between them when its context ends
(3 s at shutdown) and counts what is left as dropped. The intake's trouble goes to stderr at most once a minute
(`log intake refused an entry`), never through the logger. A key that names a
secret or a connection address (`password`, `secret`, `token`, `ticket`, `authorization`, `cookie`, `credential`,
`sdp`, `candidate`, and the like) is logged as `[redacted]`, in both outputs and inside groups, and so is everything
in a group with such a name. The check reads names only: never log a struct or map that holds a credential.

### ClickHouse

Inserts are `INSERT INTO <db>.<table> FORMAT JSONEachRow`, gzip-compressed, with `date_time_input_format=best_effort`
so times may be RFC 3339 strings. Each service's user has `async_insert = 1`, `wait_for_async_insert = 1` and
`max_execution_time = 30` on the server. `Writer` sends a table's rows when 1000 are waiting or every second, retries
a failed batch three times (not one ClickHouse refused with a 4xx, such as a missing grant), and holds at most 50 000
rows: past that `Add` answers `ErrFull`, which the caller counts.

### Counts in Redis

`limit.Take` and `limit.GiveBack` run the API's `TAKE` script and `giveBack` (`src/services/cache/cache-manager.ts`) on
the API's keys, so a count either side adds is the other's too. `Take` refuses when the count plus what it adds would
pass the maximum, starts the count's lapse (whole seconds) at its first addition, and answers how long until the count
lapses when it refuses. `limit.Window` is a fixed window of its own keys: the first call opens it, a call past its size
is refused with what is left of it, and a window Redis can't answer lets the call through.

### The client's address

`clientip.Proxies.Address` is the API's `clientAddress` (`src/shared/utils/network.ts`): the peer, or, while the peer is
a trusted proxy, the last address in `X-Forwarded-For`, and so on back. An address mapped into IPv6 comes out as IPv4, a
hop that isn't an address stops the walk, and loopback is always trusted. `TRUSTED_PROXIES` lists addresses and CIDR
ranges, the API's own value.

### Redis

RESP2 with `AUTH <user> <password>` and `SELECT`, no `HELLO`, no client name and no `CLIENT SETINFO`, so a user
limited to its prefix needs only `+@connection` beyond its own commands.

## Shutdown

On SIGTERM: `/readyz` answers 503, `Stopping()` closes, the `OnDrain` functions start, the app waits `SHUTDOWN_DRAIN`
while Kubernetes takes the pod out of its Services, the servers finish the requests in flight and the workers' context
is cancelled, the app waits for the `OnDrain` functions, all within `SHUTDOWN_TIMEOUT` after the drain, then the
`OnStop` steps run newest first, and the logger posts what it holds. A worker or server that fails stops the app the
same way, without the drain, and `Main` exits 1.

A server's `Shutdown` doesn't wait for hijacked connections, such as WebSockets. A service that holds them registers
`a.OnDrain(name, fn)`: `fn` tells its peers to go and returns once they have, or when its context ends at the shutdown
deadline, so the connections end while the datastores are still open. Past the deadline the app logs `connections
still open at the shutdown deadline` and goes on to the `OnStop` steps.

## Tests

```sh
go test -race ./...
```

Postgres, Redis and ClickHouse are stood in for (an unreachable address, miniredis, an `httptest` server that reads
what ClickHouse's HTTP interface would), so the tests need nothing running. CI runs them with `gofmt` and `go vet` on
every push to `main`, every tag and every pull request.

## Releasing

`main` only. Tag the next version on `main` and push the tag; the services pin it in their `go.mod`:

```sh
git tag v0.3.1 && git push origin v0.3.1
```

A change to a contract above is a minor version (`v0.4.0`), released together with the API change it matches.
