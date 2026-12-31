<img align="right" src="https://images.luminyra.dev/luminyra/github/resil/logo-v5.webp" alt="An open spring-loaded circuit breaker." width="96" height="96">

# resil

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/resil.svg)](https://pkg.go.dev/github.com/luminyra/resil)
[![CI](https://github.com/luminyra/resil/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/resil/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/resil)](https://goreportcard.com/report/github.com/luminyra/resil)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

resil keeps your program working when the databases, APIs and services it calls do not: it retries calls that failed for a moment, stops calling a dependency that keeps failing, caps how many calls a slow dependency can tie up, keeps calls within a rate limit, sends a backup call when one is slow, and gives up on calls that take too long.

It has six building blocks, `Retry`, `Breaker`, `Bulkhead`, `Limiter` (with `KeyedLimiter` for one limit per caller), `Hedge` and `Timeout`, with the same two methods each, and they nest like ordinary function calls. For proxies, gateways and busy servers it adds the pieces that keep overload from spreading: a `RetryBudget`, an `AdaptiveLimiter`, a CPU `Shedder`, and, for load balancers, `PeakEWMA` latency and an `OutlierDetector`. For anti-abuse controls across many nodes, a `SharedLimiter` keeps per-key limits in a store every process shares, and `Bans` bans keys that keep misbehaving for escalating durations; `SQLCounterStore` keeps the limits in PostgreSQL or SQLite, and [`resil/nats`](nats) keeps both on NATS JetStream, and [`resil/redis`](redis) keeps the limits in Redis.

- **Retries with backoff.** Exponential backoff with a cap and jitter, a zero value that is ready to use, and `Stop` for errors that another attempt cannot fix.
- **Circuit breaking.** Open after N failures in a row or when a failure rate is reached over a sliding window; fail fast with `ErrOpen`; probe once after a cooldown.
- **Bulkheads.** At most N calls in flight per dependency; the rest wait up to `MaxWait` in arrival order, then fail fast with `ErrFull`.
- **Rate limits.** A token bucket with a burst, for quotas such as 100 calls a second; calls beyond it wait up to `MaxWait` in arrival order, then fail fast with `ErrLimited`.
- **Hedged calls.** Start a backup call after `Delay`, use the first success, and cancel and wait for the rest.
- **Retry budgets.** Cap retries to a share of recent requests, 20% by default, so that retries cannot multiply the load on a dependency that is already down.
- **Adaptive concurrency.** A limit on calls in flight that finds itself from observed latency (Netflix's Gradient2) and fails fast with `ErrOverloaded`.
- **CPU load shedding.** Reject work with `ErrOverloaded` while the process uses more than 90% of its CPU; the check is one atomic load.
- **Load balancer signals.** Peak-EWMA latency per endpoint for power-of-two-choices balancing, and Envoy-style outlier ejection with exponential backoff and a cap on how many endpoints are out at once.
- **Limits across nodes.** Per-user or per-address limits that hold however requests are spread over processes, with one atomic counter add per call or per batch, and an explicit policy for when the store is down.
- **Escalating bans.** Ban a key after N violations within a window, for 1, 30, then 60 minutes by default, forgive one step a day, and answer `Banned` from memory.
- **Timeouts that tell their own deadline apart.** A call that ran out of time matches `ErrTimeout`, so it is retried and counted as a failure, while a request the caller cancelled is neither.
- **Plain Go.** Errors come back unchanged, every call takes a `context.Context`, and `Get` is a Go 1.27 generic method that returns your value.
- **Nothing in the way.** A closed breaker adds 11 ns, a first-try success adds 4 ns, neither allocates, and only `Hedge` and `Shedder` start goroutines.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/resil/cover.webp" alt="A spring-return circuit breaker with separated copper contacts and a timer." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [Performance](#performance) · [API at a glance](#api-at-a-glance)

## When to use it

resil is for code that calls something over the network: HTTP and gRPC clients, database queries, message brokers, third-party APIs. Use `Retry` when failures are usually brief, `Breaker` when a dependency can be down for a while and waiting on it would pile up requests, `Bulkhead` when a slow dependency must not take every goroutine or connection with it, `Limiter` when a dependency allows only so many calls per second or minute, `Hedge` when some replicas are occasionally slow and a duplicate read is cheap, and `Timeout` when a call can hang.

In a gateway or a proxy, where one slow backend can take every request with it, add a `RetryBudget` to the retries, an `AdaptiveLimiter` per backend or in front of the whole server, and a `Shedder` at the front door. A load balancer can rank endpoints by `PeakEWMA` latency and skip those an `OutlierDetector` has ejected.

Only retry operations that are safe to repeat: reads, and writes with an idempotency key. Do not wrap calls to code in the same process; a panic or a bug will not go away on the second attempt. `Limiter` limits the calls your program makes; to limit the requests your server accepts per user or per IP, use a `KeyedLimiter`, which gives each key its own bucket. When those requests are spread over several instances and the limit must hold for all of them together, such as message sends per user on a chat backend, use a `SharedLimiter`, and `Bans` for callers that keep hitting it.

## Install

```sh
go get github.com/luminyra/resil
```

resil requires Go 1.27 or later. It uses the standard library and the Luminyra foundation libraries `conc` and `fp`.

`SQLCounterStore`, which keeps `SharedLimiter` counters in PostgreSQL or SQLite, uses `database/sql` only; bring your own driver, such as pgx. The NATS stores for `SharedLimiter` and `Bans`, and the Redis store for `SharedLimiter`, are modules of their own, so that only programs that use them depend on nats.go or go-redis:

```sh
go get github.com/luminyra/resil/nats
go get github.com/luminyra/resil/redis
```

## Getting started

The program below looks up a product price from a service that fails twice before it answers. Copy it into `main.go` and run it with `go run .`:

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/resil"
)

var calls int

// fetchPrice stands in for an HTTP call that fails now and then.
func fetchPrice(ctx context.Context) (float64, error) {
	calls++
	if calls < 3 {
		return 0, errors.New("503 service unavailable")
	}
	return 101.5, nil
}

func main() {
	retry := resil.Retry{
		Attempts: 5,                      // try up to five times
		Delay:    100 * time.Millisecond, // wait 100ms, then 200ms, 400ms...
		OnRetry: func(attempt int, err error, wait time.Duration) {
			fmt.Printf("attempt %d failed: %v; retrying in %s\n", attempt, err, wait)
		},
	}

	price, err := retry.Get(context.Background(), fetchPrice)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("price:", price)
}
```

The first two attempts fail, and the third succeeds:

```text
attempt 1 failed: 503 service unavailable; retrying in 100ms
attempt 2 failed: 503 service unavailable; retrying in 200ms
price: 101.5
```

Three things to notice:

1. **`Get` returns your value and an error**, like the function it wraps. `Do` is the same for functions that return only an error.
2. **The error is op's own last error**, so `errors.Is` and `errors.As` work as if resil were not there.
3. **`Retry` is a plain struct.** Every field is optional, `resil.Retry{}` means three attempts, and one value can be shared by all goroutines.

## Common tasks

### Stop retrying errors that will not go away

A 404 or a validation error will fail the same way every time. Return it wrapped in `Stop`, and `Retry` gives up immediately; the error keeps its message and still matches with `errors.Is`:

```go
if resp.StatusCode == http.StatusNotFound {
	return Order{}, resil.Stop(ErrNotFound)
}
```

For a rule that covers many call sites, use `Retryable` instead:

```go
resil.Retry{Retryable: func(err error) bool { return !errors.Is(err, sql.ErrNoRows) }}
```

### Spread out retries from many clients

When a service restarts, every client that was talking to it fails at once, and would retry at once too. `Jitter` shortens each wait by a random fraction, and `MaxDelay` caps how long a wait can grow (30 seconds when left at zero; `resil.NoMaxDelay` removes the cap):

```go
resil.Retry{Attempts: 8, Delay: 100 * time.Millisecond, MaxDelay: 5 * time.Second, Jitter: 0.5}
```

### Wait between attempts in your own loop

A loop that retries by itself, such as a watch that reconnects forever, can still use a `Retry`'s backoff: `Wait` sleeps `Backoff(attempt)` on a timer and reports false as soon as the context ends. `Sleep(ctx, d)` does the same for a wait you computed yourself:

```go
for attempt := 1; ; attempt++ {
	if err := watch(ctx); err == nil {
		attempt = 0
		continue
	}
	if !retry.Wait(ctx, attempt) {
		return context.Cause(ctx)
	}
}
```

### Honor a server's Retry-After

`ParseRetryAfter(resp.Header.Get("Retry-After"), time.Now())` reads the header as delay-seconds or an HTTP date (RFC 9110). It rejects anything but plain digits or one of the three date formats, so negative or fractional delays are malformed; a date in the past means retry now; a delay too long for a `time.Duration` is capped instead of overflowing. It sets no limit of its own, so cap the wait at what you are willing to honor.

### Fail fast while a dependency is down

A `Breaker` counts failures and, once it has seen enough, rejects calls with `ErrOpen` without making them. After `Cooldown` it lets one probe through: success closes it, failure opens it for another cooldown. Create one per dependency and share it:

```go
payments, err := resil.NewBreaker(resil.BreakerConfig{
	Failures: 5,                // open after five failures in a row
	Cooldown: 30 * time.Second, // probe again after 30 seconds
})

err = payments.Do(ctx, func(ctx context.Context) error {
	return client.Charge(ctx, order)
})
if errors.Is(err, resil.ErrOpen) {
	// payments is down: queue the order instead of waiting
}
```

### Trip on a failure rate instead

Under heavy traffic, "five in a row" can trip on a handful of unlucky calls. A failure rate over a sliding window is steadier:

```go
resil.BreakerConfig{
	FailureRate: 0.5,         // open when half the calls fail
	Window:      time.Minute, // over the last minute
	MinRequests: 20,          // once there are at least 20 of them
}
```

### Limit how long a call may take

`Timeout` gives the call a context that ends after the duration. The difference from `context.WithTimeout` is the error: when the timeout fires, the error matches `resil.ErrTimeout`, while a cancellation by your caller comes back untouched.

```go
order, err := resil.Timeout(2*time.Second).Get(ctx, func(ctx context.Context) (Order, error) {
	return client.FetchOrder(ctx, id)
})
```

### Cap the calls in flight

A `Bulkhead` lets at most `MaxConcurrent` calls run at once. Further calls wait up to `MaxWait` for a slot, in arrival order, and are then rejected with `ErrFull`; with no `MaxWait` they are rejected at once. Create one per dependency and share it:

```go
bulkhead, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 20, MaxWait: 50 * time.Millisecond})

err = bulkhead.Do(ctx, func(ctx context.Context) error {
	return client.Ping(ctx)
})
```

`ErrFull` and `ErrOpen` both match `ErrRejected`. A rejection says nothing about the dependency, so `Retry` does not retry it by default and a `Breaker` does not count it.

### Stay within a rate limit

A `Limiter` lets calls start at `Rate` per `Per` (one second by default) on average, and up to `Burst` at once after a quiet period. Further calls wait up to `MaxWait` for a token, in arrival order, and are rejected with `ErrLimited` as soon as it is clear the wait would be longer; with no `MaxWait` they are rejected at once. A waiting call whose context ends gives its token back only if no later call has booked one since; otherwise the token is lost, so that calls never exceed the rate. Create one per quota and share it:

```go
limiter, err := resil.NewLimiter(resil.LimiterConfig{
	Rate:    100,                   // 100 calls a second on average...
	Burst:   20,                    // ...and up to 20 at once
	MaxWait: 50 * time.Millisecond, // wait briefly for a token, then give up
})

err = limiter.Do(ctx, func(ctx context.Context) error {
	return client.Send(ctx, msg)
})
```

`ErrLimited` matches `ErrRejected` too. Where there is no function to wrap, such as in an HTTP handler that answers 429, `Allow` takes a token if one is free now and reports whether it did.

### Limit each caller

A `KeyedLimiter` applies the same `LimiterConfig` to every key, such as a client address, an account or a tenant, so one busy caller cannot use up the others' quota. It has the same methods as a `Limiter`, each taking the key:

```go
perClient, err := resil.NewKeyedLimiter(resil.LimiterConfig{
	Rate:  60,          // 60 requests a minute per address...
	Per:   time.Minute,
	Burst: 30,          // ...and up to 30 at once
}, 100_000)             // remember up to 100,000 addresses

if !perClient.Allow(clientIP) {
	http.Error(w, "too many requests", http.StatusTooManyRequests)
	return
}
```

It keeps a bucket only for keys that have not refilled, and forgets refilled buckets first, since a full bucket is the same as a new one. When more keys than the maximum are refilling at once, it forgets the least recently used, and that key starts again with a full bucket; size the maximum above the number of callers you expect within one refill period. A rejected call counts as a use, so a caller cannot push out its own bucket by being rejected. Limits live in the process: with several instances, each enforces its own; a `SharedLimiter` enforces one limit across all of them.

### Read a limit from configuration

A `LimiterConfig` reads and writes a short text form, so it can sit in a configuration file or an environment variable as it is:

```go
type Config struct {
	PerClient resil.LimiterConfig `toml:"per_client" env:"PER_CLIENT" default:"60/1m burst=30"`
}
```

The form is `rate/period`, then optionally `burst=n` and `wait=duration`: `60/1m burst=30`, `5/1s wait=100ms`. `String` writes the same form, so logs show `60/1m burst=30` rather than a struct.

### Limit each caller across all nodes

A `SharedLimiter` allows each key `Limit` calls per `Window` across every process that shares its `CounterStore`, such as 20 messages a second per user on whichever connection node the user is on, or five sign-in attempts a minute per address on whichever API instance gets them. Calls beyond the limit fail fast with `ErrLimited`; `Allow` takes a context, since a call may ask the store:

```go
store, err := nats.NewCounterStore(ctx, nats.CounterConfig{JetStream: js, MaxWindow: time.Second})

sends, err := resil.NewSharedLimiter(store, "send", resil.SharedLimiterConfig{
	Limit:   20,             // 20 messages a second per user, on all nodes together
	Batch:   5,              // take 5 from the store at a time
	Failure: resil.FailLocal, // limit each node alone while NATS is down
})

if !sends.Allow(ctx, userID) {
	return status.Error(codes.ResourceExhausted, "slow down")
}
```

With `Batch` left at 1, each admitted call is one round trip to the store and the limit is exact. A larger batch books that many calls at once and admits the rest of the batch without a round trip; the price is that a node may hold booked calls it never uses, so with several nodes on one key up to (nodes × (`Batch` − 1)) calls a window go unused. A batch never admits more than the limit. A key over its limit is rejected in the process, without a round trip, for the rest of the window.

`Failure` says what happens while the store cannot be reached, after `StoreTimeout` (100 ms) or an error: `FailLocal`, the default, limits each process on its own, so up to N times the limit gets through N processes meanwhile; `FailOpen` admits every call; `FailClosed` rejects every call with an error that matches `ErrRejected` (not `ErrLimited`) and wraps the store's error. After three failures in a row the store is skipped for a second, so callers do not each wait out the timeout. `OnStoreError` reports each error. `NewMemoryCounterStore` keeps the counters in the process, for tests and single instances.

### Keep shared limits in Redis

With Redis, or a server that speaks its protocol such as Valkey, `redis.Open` takes a `redis.Config`, a section of a configuration file with a `url` and a key `prefix`, and makes the client, which `Close` closes:

```go
store, err := redis.Open(redis.Config{URL: "redis://:password@redis:6379/0", Prefix: "auth:"})
if err != nil {
	return err
}
defer store.Close()
```

A program that has a `go-redis` client already, of a single server, a cluster or sentinels, gives it to `redis.NewCounterStore` instead. Set that client's `ContextTimeoutEnabled`, without which `go-redis` ignores the limiter's `StoreTimeout` and waits its own `ReadTimeout`, 3 seconds, for a server that has stopped answering:

```go
client := goredis.NewClient(&goredis.Options{Addr: "redis:6379", ContextTimeoutEnabled: true})
store, err := redis.NewCounterStore(redis.CounterConfig{Client: client, Prefix: "auth:"})
```

Each counter is a key that expires by itself. `DeleteExpired` does nothing, so that a program can sweep this store as it does a `SQLCounterStore`.

### Keep shared limits in your database

A service that already has PostgreSQL, and no Redis or NATS, can keep the counters of a `SharedLimiter` in a table with `SQLCounterStore`, through `database/sql` and the driver you already use:

```go
store, err := resil.NewSQLCounterStore(db, "auth.rate_limits") // "" means resil_counters
if err != nil {
	return err
}
// Once, or add store.Schema() to your migrations.
if err := store.CreateTable(ctx); err != nil {
	return err
}

signIns, err := resil.NewSharedLimiter(store, "sign-in", resil.SharedLimiterConfig{
	Limit:  5,
	Window: time.Minute,
})

// In a periodic job, such as every ten minutes:
removed, err := store.DeleteExpired(ctx)
```

The table has one row per key and window:

```sql
CREATE TABLE IF NOT EXISTS auth.rate_limits (
	counter_key TEXT PRIMARY KEY,
	total BIGINT NOT NULL,
	expires_ms BIGINT NOT NULL
)
```

`Add` is one upsert that returns the new total, and starts a row over once its `expires_ms` (Unix milliseconds, from the process's clock) has passed; `Load` reads the row by its primary key and ignores it once expired. So a call costs one statement, and the first call of a key in a window two, as with any store; set `Batch` to make round trips rarer. Expired rows stay until `DeleteExpired` removes them, which nothing calls for you. The statements run on PostgreSQL and on SQLite 3.35 or later; MySQL lacks `RETURNING`, so implement `CounterStore` there yourself. The table name may carry a schema and must be letters, digits and underscores. Call `Allow` outside a transaction: one that rolls back gives the call back.

The store's statements go straight to `database/sql`, so a hook that your database library runs around its own queries does not see them. `WithHook` returns a copy of the store that reports each statement, as a `SQLStatement` with the same `Op`, `Table` and `SQL` fields as cask's `Statement`, to a `SQLHook`. To trace them with the cask hook from `obs/otelcask`:

```go
hook := otelcask.Hook(ins) // the cask.Hook your cask.DB uses
store = store.WithHook(func(ctx context.Context, s resil.SQLStatement) (context.Context, func(error)) {
	return hook(ctx, cask.Statement{System: "postgresql", Op: s.Op, Table: s.Table, SQL: s.SQL})
})
```

A `Load` that finds no row reports no error to the hook.

This replaces a hand-written limiter that keeps a token bucket per key in the database, such as a GCRA `tat` column updated with `INSERT ... ON CONFLICT ... WHERE`, with the store, its cleanup and `SharedLimiter`'s local shortcuts: a key over its limit is rejected without a statement for the rest of the window, and `Failure` decides what happens while the database is down. The counting is not the same, so switching is a choice, not a refactoring:

- GCRA admits a burst and then one call per interval: `Rate: 5, Per: time.Minute, Burst: 5` lets five calls through at once, then one every 12 seconds. A `SharedLimiter` with `Limit: 5, Window: time.Minute` admits five calls in a minute, estimated from two fixed windows: the previous window's count weighted by how much of it still overlaps the last minute, plus the current one's. A key that used its five calls at 00:59 gets almost nothing at 01:00 and its whole limit back by 02:00, where GCRA would give one call back every 12 seconds.
- The estimate assumes the previous window's calls were spread evenly, so it can admit a little more or less than a true sliding window; GCRA is exact.
- GCRA in SQL refuses a call without writing; an `Add` that goes over the limit still adds to the window's counter, which only means the key stays rejected for the rest of the window.
- The database's `now()` serves every instance alike in a hand-written query; `SQLCounterStore` uses each process's clock, like the windows themselves.
- Keys are stored as given (`name:key@window`, or `#` and a SHA-256 digest for keys that are longer than 64 bytes, not valid UTF-8 or contain a NUL byte, which SQL text columns refuse); hash keys before passing them in if they hold personal data, such as client addresses, that should not sit in the database in the clear.

### Ban callers that keep misbehaving

`Bans` records violations per key and bans a key once it has `Threshold` violations within `Window`: for one minute the first time, 30 minutes the next, then an hour (the `Ladder`). Each `Forgive` period (a day) after a ban brings the key one step back down. Check `Banned` before serving a key, or wrap the work in `Do`, which fails with `ErrBanned`:

```go
store, err := nats.NewBanStore(ctx, nats.BanConfig{JetStream: js})

bans, err := resil.NewBans(store, "send", resil.BanConfig{
	Threshold: 10,          // ten rejected sends...
	Window:    time.Minute, // ...within a minute
	OnBan: func(user string, d time.Duration) {
		slog.Warn("banned", "user", user, "for", d)
		hub.Disconnect(user)
	},
})
go bans.Watch(ctx) // keep every active ban in memory

if d, banned := bans.Banned(ctx, userID); banned {
	return fmt.Errorf("banned for %s", d.Round(time.Second))
}
if !sends.Allow(ctx, userID) {
	bans.Violation(ctx, userID)
	return errSlowDown
}
```

`Ban` bans a key at once, for the next step of its ladder, and `Unban` lifts a ban and forgets the key's history. With `Watch` running on a store that supports it, as the NATS store does, every active ban is kept in the process and `Banned` is a map lookup; without it, `Banned` caches what it read from the store for `CacheTTL` (one second), so a ban recorded on another node applies here within that time. While the store is down, a ban this process knows of still holds until it ends, and `Failure` decides the rest: `FailLocal` records violations and bans in the process, `FailOpen` treats unknown keys as not banned, and `FailClosed` treats every key as banned.

### Send a backup call when one is slow

A `Hedge` starts another call each time `Delay` passes without a success, up to `Attempts` calls (two by default), and returns the first success. The other calls are cancelled, and `Get` returns once they have finished. Set `Delay` around the dependency's 95th percentile latency, and only hedge calls that are safe to run twice at once, such as reads:

```go
order, err := resil.Hedge{Delay: 80 * time.Millisecond}.Get(ctx, func(ctx context.Context) (Order, error) {
	return client.FetchOrder(ctx, id)
})
```

When a call fails while no other is running, the next one starts at once; when every call fails, `Get` returns the last error. Put the hedge right inside the retry, so that every backup call goes through the bulkhead and the breaker. A breaker does not count a backup call that was cancelled because another call won.

### Cap retries to a share of the traffic

`Attempts: 3` means up to three calls per request. When a dependency fails every call, that triples its load at the worst moment. A `RetryBudget` caps retries across all requests instead: by default they may add 20% to the requests of the last ten seconds, plus ten retries a second for quiet periods. Create one per dependency and set it on every `Retry` that calls it:

```go
budget, err := resil.NewRetryBudget(resil.RetryBudgetConfig{}) // 20% plus 10 a second

retry := resil.Retry{Attempts: 3, Budget: budget}
```

Once the budget is spent, `Retry` returns the last error as if it had run out of attempts. Without a `Retry`, call `budget.Deposit()` for each request and retry only when `budget.Withdraw()` reports true.

### Let the concurrency limit find itself

A `Bulkhead` needs you to know how many calls a dependency can take. An `AdaptiveLimiter` measures it: while calls are as fast as usual the limit grows, and when they slow down, a sign that the dependency is queueing, it shrinks. Calls beyond the limit fail fast with `ErrOverloaded`:

```go
limiter, err := resil.NewAdaptiveLimiter(resil.AdaptiveLimiterConfig{MaxLimit: 500})

err = limiter.Do(ctx, func(ctx context.Context) error {
	return backend.Call(ctx, req)
})
```

Where there is no function to wrap, such as in a proxy that streams a response, take a permit and release it when the call ends. Only the first call to `Done` or `Ignore` takes effect, including across copies. `Done` records the latency; `Ignore` releases without recording, for calls the client cancelled:

```go
permit, ok := limiter.Acquire()
if !ok {
	return status.Error(codes.ResourceExhausted, "overloaded")
}
defer permit.Done()
```

`Do` and `Get` record every call except panics, rejections and calls whose caller gave up. Record failed calls too: a call that timed out is the clearest sign of overload.

### Shed load when the CPU is full

A `Shedder` samples the process's CPU usage in the background and rejects work while its average is above `Threshold` (90% by default), so that an overloaded server answers some requests quickly instead of all of them slowly. `Allow` reads one atomic value:

```go
shedder, err := resil.NewShedder(resil.ShedderConfig{Threshold: 0.85})
defer shedder.Close()

if !shedder.Allow() {
	http.Error(w, "overloaded", http.StatusServiceUnavailable)
	return
}
```

Usage is a share of the CPU time the process may use: wall time times `GOMAXPROCS` or, on Linux, the cgroup CPU limit if that is lower. The two differ for a container limited to a fraction of a CPU, where Go rounds `GOMAXPROCS` up to at least 2. The available time is added up sample by sample, so it stays right when Go changes `GOMAXPROCS` while the process runs.

### Pick the faster endpoint

A `PeakEWMA` keeps an endpoint's latency the way Finagle and Linkerd balancers do: a slow call raises the average at once, fast calls bring it down over `Decay` (ten seconds by default), and an endpoint left alone drifts back toward zero so it gets tried again. Keep one per endpoint, and pick the better of two random endpoints by latency times load:

```go
start := time.Now()
err := call(ctx, ep)
ep.latency.Observe(time.Since(start))

// When picking: compare two random endpoints.
cost := func(ep *endpoint) float64 {
	return float64(ep.latency.Value()) * float64(ep.inflight.Load()+1)
}
```

### Stop sending to a failing endpoint

An `OutlierDetector` ejects endpoints that keep failing, with the semantics of Envoy's outlier detection: after five failures in a row by default, or at a `FailureRate`, for 30 seconds the first time and twice as long each time after, up to five minutes. No more than `MaxEjectedFraction` of the endpoints (10%) are ejected at once, so a fault on your side cannot empty the pool. The key can be any comparable type:

```go
outliers, err := resil.NewOutlierDetector(resil.OutlierConfig[string]{
	ConsecutiveFailures: 5,
	MaxEjectedFraction:  0.3,
	OnEject: func(addr string, d time.Duration) {
		slog.Warn("ejected endpoint", "addr", addr, "for", d)
	},
})
for _, addr := range addrs {
	outliers.Add(addr)
}

// After each call:
if isConnectionError(err) || is5xx(resp) {
	outliers.Failure(addr)
} else {
	outliers.Success(addr)
}

// When picking: skip addresses for which outliers.Ejected(addr) is true.
```

An ejected endpoint returns by itself once its time is up. Each `Interval` (ten seconds) it then stays healthy takes one doubling back off its next ejection. As in Envoy, the first ejection is always allowed, so a pool of one can be ejected; a balancer that finds every endpoint ejected should use them anyway.

### Combine them

To request a shipping quote, nest the calls as closures. A retry around a breaker around a timeout gives each attempt its own deadline, counts slow attempts as failures, and stops retrying the moment the breaker opens:

```go
quote, err := retry.Get(ctx, func(ctx context.Context) (Quote, error) {
	return breaker.Get(ctx, func(ctx context.Context) (Quote, error) {
		return resil.Timeout(time.Second).Get(ctx, fetchQuote)
	})
})
```

Add a bulkhead between the retry and the breaker. Each attempt then holds a slot only while it runs, not while the retry waits, and a full bulkhead stops the retry at once. A limiter goes right outside the bulkhead, so that every attempt takes a token and a call waiting for a token does not hold a slot:

```go
quote, err := retry.Get(ctx, func(ctx context.Context) (Quote, error) {
	return limiter.Get(ctx, func(ctx context.Context) (Quote, error) {
		return bulkhead.Get(ctx, func(ctx context.Context) (Quote, error) {
			return breaker.Get(ctx, func(ctx context.Context) (Quote, error) {
				return resil.Timeout(time.Second).Get(ctx, fetchQuote)
			})
		})
	})
})
```

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/resil/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/resil/demo.webp" alt="The first attempt times out after 100 ms, the second returns a 502, and the third returns a quote of 101.5. The retries wait 20 ms and 40 ms, and the breaker stays closed." width="760"></a>
</p>

### Log retries and state changes

`OnRetry` and `OnStateChange` are plain functions, so any logger works:

```go
resil.Retry{OnRetry: func(attempt int, err error, wait time.Duration) {
	slog.Warn("retrying", "attempt", attempt, "err", err, "wait", wait)
}}

resil.BreakerConfig{OnStateChange: func(from, to resil.State) {
	slog.Error("breaker changed state", "from", from, "to", to)
}}
```

### Test code that waits

resil reads the clock and sleeps through the `time` package, so `testing/synctest` runs retries and cooldowns instantly:

```go
synctest.Test(t, func(t *testing.T) {
	err := resil.Retry{Attempts: 5, Delay: time.Second}.Do(t.Context(), flaky)
	// 15 seconds of backoff, no real waiting
})
```

## How it works

**Retry** calls the operation on your goroutine. After a failure it checks, in order: was the error wrapped with `Stop`, are there attempts left, has your context ended, and does `Retryable` (by default: anything but a rejection matching `ErrRejected`) accept the error. It then waits `Delay × Multiplierⁿ⁻¹`, capped by `MaxDelay` (by default 30 seconds, or `Delay` if longer) and shortened by `Jitter`, on a timer that your context can interrupt. If the context ends during a wait, the returned error matches the context's error, its cause and the last failure. A context that has already ended returns its cause without running the operation.

**Breaker** is a state machine behind one mutex:

| State | Calls | Moves to |
| --- | --- | --- |
| Closed | run and counted | Open, when the failure threshold is reached |
| Open | rejected with `ErrOpen` | Half-open, once `Cooldown` has passed |
| Half-open | one probe runs, the rest are rejected; another one may start when it still runs after `Cooldown` | Closed if the probe succeeds, Open if it fails |

The breaker moves from open to half-open lazily, on the next call or `State`, so it needs no background goroutine. Every state change starts a new generation, and a call that started in an earlier generation is not counted when it finishes, so a slow failure from before the breaker opened cannot reopen it after it has recovered. A panic in the operation counts as a failure and keeps propagating; a panic in `OnStateChange` or `IsFailure` propagates too but releases the call without counting it, so a half-open breaker never gets stuck. A call whose own context was cancelled or timed out, and that returned the context's error or its cause, is not counted at all, because it says nothing about the dependency; neither is a rejection by an inner bulkhead, limiter or breaker. The failure rate is measured over ten buckets that expire one at a time, so its memory use is fixed.

**Bulkhead** is a FIFO semaphore from [conc](https://github.com/luminyra/conc) with one unit per slot. A call takes a free slot at once if no one is queued, otherwise it waits on a context bounded by `MaxWait` and by your context: when `MaxWait` passes it gets `ErrFull`, when your context ends it gets your context's cause. The slot is released when the operation returns, panics or calls `runtime.Goexit`, and the operation runs on your goroutine.

**Limiter** keeps its token bucket as a single time behind one mutex: the moment the bucket will be full again, given the calls so far (the generic cell rate algorithm). Each call moves that moment one interval (`Per / Rate`) later, and may start once it is at most `Burst` intervals ahead of now; otherwise the call books its token and sleeps until it is due, so waiting calls go in the order they booked. A call whose wait would exceed `MaxWait`, or outlast its context's deadline, books nothing and gets `ErrLimited` at once, and a call whose context ends while it waits gives its token back. The arithmetic is in whole nanoseconds, so tokens never drift, and nothing runs in the background.

**Hedge** runs each call on its own goroutine with a context that ends when the hedge is done, and waits for every call before it returns, so no goroutine outlives it. A call that panics cancels the others, and `Get` re-panics with a `conc.Panic` carrying the original stack once they have finished. A failure that is not worth another call, by default one wrapped with `Stop` or matching `ErrRejected` (see `Hedge.Retryable`), ends the hedge at once instead of starting the next call.

**RetryBudget** counts requests and retries over a sliding window of ten buckets, each a set of atomic counters stamped with its period, so neither `Deposit` nor `Withdraw` takes a lock. A retry is allowed while retries in the window stay at most `Ratio` × requests plus `MinPerSecond` × the window length, the same rule as Finagle's retry budget. Under concurrent use the check and the count are separate steps, so a burst of simultaneous retries can overshoot by a few.

**AdaptiveLimiter** implements Gradient2 from Netflix's [concurrency-limits](https://github.com/Netflix/concurrency-limits). Taking and releasing a slot are atomic operations; once per `Window` (with at least ten calls in it), the goroutine that ends the window takes a lock and compares the window's average latency with a long-term average over 600 windows. When the two match within `Tolerance`, the limit grows by `QueueSize`; when the window is slower, the limit is scaled by their ratio, but never below half per window, and the change is smoothed by `Smoothing`. A limit that was not at least half used in the window is left alone, since nothing was learned about it. Gradient2 was chosen over Vegas because Vegas compares latency with the lowest latency ever seen, which needs that minimum to be measured under no load and to stay true; when the dependency's normal latency changes, after a deploy or a shift in traffic, Vegas either throttles a healthy dependency or misses overload until it probes again. Gradient2's long-term average follows such changes by itself, and it is the algorithm Netflix recommends by default.

**Shedder** reads the process's CPU time every `Interval`. On Unix systems it calls getrusage, which is current at every call: busy time is the process's user and system CPU time, out of the elapsed time times `GOMAXPROCS` (or the cgroup CPU limit on Linux, if lower), summed over each interval. Elsewhere it reads `runtime/metrics`: busy time is `/cpu/classes/total` minus `/cpu/classes/idle` and minus the garbage collector's work on otherwise idle processors; the runtime updates these only when a garbage collection ends, so a reading there lags by up to one GC cycle, and a sample with no collection since the last one is skipped. Each sample is the busy share since the last one, added to an exponentially weighted average with weight 1 − `Decay`, and `Allow` reads a flag the sampler sets.

**PeakEWMA** keeps the average and the time of its last update in two atomic values. `Observe` replaces the average with a latency above it, or else mixes the latency in with weight 1 − e^(−Δt/Decay), where Δt is the time since the last update, in a compare-and-swap loop; `Value` applies the same decay toward zero without storing it. Racing observations may decay over the same few microseconds twice, which against a decay time of seconds is lost in rounding.

**OutlierDetector** keeps one small record per key in a map behind a read-write lock: a failure streak, a sliding window when `FailureRate` is set, and the end of the current ejection as an atomic value, so `Ejected` takes a read lock and, for an ejected key, reads the clock. When a key turns out to be an outlier, a lock serializes the decision: the key is ejected only if fewer than `MaxEjectedFraction` of the keys are ejected now, for `BaseEjection` doubled once per earlier ejection that has not healed, capped by `MaxEjection`. Calls that finish while a key is ejected are ignored, and its streak and window start over when it returns.

**SharedLimiter** counts with a sliding window approximated from two fixed windows, as Cloudflare's rate limiter does. Each key has a counter per window, kept by the store for two windows; a call that is the p-th of the current window, which has run for a share f of its length, is admitted while `prev × (1 − f) + p ≤ Limit`, where `prev` is the previous window's count. That keeps the burst at a window boundary, which a plain fixed window lets reach twice the limit, close to the limit, at the cost of assuming the previous window's calls were evenly spread. The algorithm was chosen for what a store can do in one round trip: a fixed-window counter is a single atomic add that returns the total, which a NATS 2.12 counter stream (`Nats-Incr`) and Redis `INCR` both answer without conflicts however many processes add at once. GCRA, which `Limiter` uses, keeps one timestamp per key that each call must read and conditionally rewrite; on a JetStream key-value bucket that is a read plus a compare-and-set, two round trips, and concurrent processes on one key keep losing the compare-and-set and retrying. Per key, a process keeps the calls it has booked, the highest count it has seen and the previous window's count, which it reads once per window; so the common call costs one add or none, and the first call of a key in a window one add and one read. A booked call that does not fit yet is kept until the previous window weighs less, and a key whose count has passed the limit is rejected locally until the window ends, so rejected calls rarely reach the store. Windows are aligned to the Unix epoch on each process's clock, so keep clocks in sync. Local state is bounded by `MaxKeys`, forgetting keys of earlier windows first.

**Bans** keeps one record per key: the times of recent violations, how many bans are not yet forgiven, and when the latest ban ends. A violation reads the record and writes it back with a compare-and-set on its revision, retrying on a conflict, so processes recording violations of one key at once all count; each write sets the record's TTL to when its last violation stops counting and its last ban is forgiven, so the store forgets keys by itself. A violation while a ban is in force is ignored, as is any violation the process already knows to be banned, without a round trip. `Watch` reads every record, then follows changes, and ignores changes older than what it has already applied.

**resil/nats** implements `CounterStore` on a JetStream stream with `AllowMsgCounter`, which needs NATS Server 2.12: each counter is a subject with only its latest message (`MaxMsgsPerSubject: 1`), an add is a publish with a `Nats-Incr` header whose acknowledgement carries the new total, and a read is a direct get of the subject's last message. Counter streams cannot use per-message TTLs, so the stream's `MaxAge` (twice `MaxWindow`, plus a second) drops old windows; give limits with very different windows stores of their own. `BanStore` is a key-value bucket with per-key TTLs (`LimitMarkerTTL`, NATS Server 2.11): records are JSON, writes compare the key's revision, `Unban` purges the key, and `Watch` is a key watcher. Run `make integration` to test both against a disposable `nats:2.12.15-alpine` container, and `resil/redis` against a `redis:8.12.2-alpine` one.

**SQLCounterStore** keeps one row per counter with an expiry in Unix milliseconds. `Add` is `INSERT ... ON CONFLICT (counter_key) DO UPDATE SET total = CASE WHEN cur.expires_ms <= now THEN EXCLUDED.total ELSE cur.total + EXCLUDED.total END, ... RETURNING total`, so concurrent adds to a counter serialize on its row lock and each gets its own total, and an expired row starts over in the same statement. Expiry is rounded up to the millisecond and computed on the caller's clock, since the SQL has to run on PostgreSQL and SQLite alike, which have no common clock function. `make integration` runs the store, including two limiters sharing a table and concurrent adds, against SQLite and a disposable PostgreSQL 18.7 container; the drivers live in the separate `internal/integration` module, so resil depends on neither.

**Timeout** derives a context with `context.WithTimeoutCause` and checks, when the operation fails, whether that cause fired while your context was still running. It never abandons a running operation, so the operation must return when its context ends.

## Performance

Measured with the benchmarks in this repository (`make bench`; Go 1.27.4, linux/arm64, 5 CPUs). Run them on your hardware for numbers that matter to you.

| Operation | Time | Allocations |
| --- | --- | --- |
| `Retry.Get`, first attempt succeeds | 4 ns | 0 |
| `Breaker.Get`, closed, `Failures` mode | 11 ns | 0 |
| `Breaker.Get`, closed, `FailureRate` mode | 47 ns | 0 |
| `Breaker.Get`, open (rejected) | 23 ns | 0 |
| `Breaker.Get` from 5 goroutines at once | 121 ns per call | 0 |
| `Bulkhead.Do`, free slot | 12 ns | 0 |
| `Limiter.Do`, token available ¹ | 42 ns | 0 |
| `Limiter.Do`, rejected ¹ | 42 ns | 0 |
| `Limiter.Do` from 10 goroutines at once ¹ | 100 ns per call | 0 |
| `KeyedLimiter.Allow`, 1,024 keys ¹ | 186 ns | 0 |
| `Hedge.Do`, first call succeeds | 0.7 µs | 9 |
| `RetryBudget.Deposit` ¹ | 23 ns | 0 |
| `RetryBudget.Withdraw` ¹ | 33 ns | 0 |
| `AdaptiveLimiter.Acquire` and `Permit.Done` ² | 36 ns | 1 |
| `AdaptiveLimiter.Do` ² | 40 ns | 1 |
| `AdaptiveLimiter` from 10 goroutines at once ² | 268 ns per call | 1 |
| `Shedder.Allow` from 10 goroutines at once ¹ | 0.2 ns per call | 0 |
| `PeakEWMA.Observe` ¹ | 49 ns | 0 |
| `PeakEWMA.Value` ¹ | 47 ns | 0 |
| `OutlierDetector.Ejected`, 64 keys ¹ | 9 ns | 0 |
| `OutlierDetector.Success`, 64 keys ¹ | 12 ns | 0 |

¹ Measured on an Apple M4 (Go 1.27.3, darwin/arm64, 10 CPUs), not on the machine above, so compare these rows with each other rather than with the rest of the table.

² Measured on an Apple M4 with Go 1.27.5, darwin/arm64 and 10 CPUs. Each acquired permit allocates a shared release flag.

The figures are the overhead around an operation that returns immediately; a network call takes thousands of times longer. `FailureRate` mode reads the clock on every call, which `Failures` mode does not. A limiter reads the clock on every call too, which is most of its cost, and allocates a timer only when a call has to wait. A breaker serializes its bookkeeping through one lock, so under heavy concurrency use one breaker per dependency rather than one for everything. `Timeout` costs what `context.WithTimeout` costs, and a retry allocates its timer only when it has to wait. A `RetryBudget`, an `AdaptiveLimiter` (twice per call, to time it) and a `PeakEWMA` read the clock too, which is most of their cost; an `OutlierDetector` reads it only for ejected keys or with `FailureRate`. An adaptive limiter's slot counter is shared by every call, so under heavy concurrency the calls contend for it, as they do for a bulkhead's.

## API at a glance

| Task | API |
| --- | --- |
| Retry with backoff | `Retry{...}.Do`, `Retry{...}.Get` |
| Never retry an error | `Stop(err)`, `Retry.Retryable` |
| Wait out a backoff in your own loop | `Retry.Wait(ctx, attempt)`, `Retry.Backoff`, `Sleep(ctx, d)` |
| Read a Retry-After header | `ParseRetryAfter(value, now)` |
| Create a circuit breaker | `NewBreaker(BreakerConfig)` |
| Call through a breaker | `Breaker.Do`, `Breaker.Get`, `Breaker.State` |
| Create a bulkhead | `NewBulkhead(BulkheadConfig)` |
| Call through a bulkhead | `Bulkhead.Do`, `Bulkhead.Get` |
| Create a rate limiter | `NewLimiter(LimiterConfig)` |
| Call through a limiter | `Limiter.Do`, `Limiter.Get`, `Limiter.Allow` |
| Read a limit from text | `LimiterConfig.UnmarshalText`, `LimiterConfig.MarshalText`, `LimiterConfig.String` |
| Limit each key separately | `NewKeyedLimiter(LimiterConfig, maxKeys)`, `KeyedLimiter.Do`, `KeyedLimiter.Get`, `KeyedLimiter.Allow` |
| Limit each key across processes | `NewSharedLimiter(CounterStore, name, SharedLimiterConfig)`, `SharedLimiter.Do`, `SharedLimiter.Get`, `SharedLimiter.Allow`, `NewMemoryCounterStore` |
| Ban keys that keep misbehaving | `NewBans(BanStore, name, BanConfig)`, `Bans.Violation`, `Bans.Ban`, `Bans.Banned`, `Bans.Unban`, `Bans.Watch`, `Bans.Do`, `Bans.Get`, `NewMemoryBanStore` |
| Keep shared limits in PostgreSQL or SQLite | `NewSQLCounterStore(db, table)`, `SQLCounterStore.Schema`, `SQLCounterStore.CreateTable`, `SQLCounterStore.DeleteExpired`, `DefaultCounterTable` |
| Trace or measure the SQL store's statements | `SQLCounterStore.WithHook(SQLHook)`, `SQLStatement` |
| Choose what happens when a store is down | `StoreFailure`: `FailLocal`, `FailOpen`, `FailClosed` |
| Keep limits and bans in NATS | `nats.NewCounterStore(ctx, nats.CounterConfig)`, `nats.NewBanStore(ctx, nats.BanConfig)` in `github.com/luminyra/resil/nats` |
| Keep shared limits in Redis | `redis.Open(redis.Config)`, `redis.NewCounterStore(redis.CounterConfig)`, `CounterStore.Close`, `DefaultPrefix` in `github.com/luminyra/resil/redis` |
| Hedge a slow call | `Hedge{...}.Do`, `Hedge{...}.Get` |
| Limit a call's duration | `Timeout(d).Do`, `Timeout(d).Get` |
| Cap retries to a share of requests | `NewRetryBudget(RetryBudgetConfig)`, `Retry.Budget`, `RetryBudget.Deposit`, `RetryBudget.Withdraw` |
| Limit concurrency from latency | `NewAdaptiveLimiter(AdaptiveLimiterConfig)`, `AdaptiveLimiter.Do`, `AdaptiveLimiter.Get`, `AdaptiveLimiter.Acquire`, `Permit.Done`, `Permit.Ignore`, `AdaptiveLimiter.Limit` |
| Shed load on high CPU | `NewShedder(ShedderConfig)`, `Shedder.Allow`, `Shedder.Do`, `Shedder.Get`, `Shedder.Usage`, `Shedder.Close` |
| Track endpoint latency | `NewPeakEWMA(PeakEWMAConfig)`, `PeakEWMA.Observe`, `PeakEWMA.Value` |
| Eject failing endpoints | `NewOutlierDetector(OutlierConfig[K])`, `OutlierDetector.Success`, `OutlierDetector.Failure`, `OutlierDetector.Ejected`, `OutlierDetector.Add`, `OutlierDetector.Remove` |
| Errors to check | `ErrRejected` (matched by `ErrOpen`, `ErrFull`, `ErrLimited`, `ErrOverloaded` and `ErrBanned`), `ErrTimeout`, `ErrStoreConflict` |

The [Go package reference](https://pkg.go.dev/github.com/luminyra/resil) documents the API. Run the [package examples](example_test.go) with `make examples` to try order lookup retries, payment gateway recovery, shipping quotes, shared sign-in limits and bans.

## Versioning

resil follows [semantic versioning](https://semver.org). Until v1.0.0, a minor release may change the API; every change is listed in the [changelog](CHANGELOG.md). It supports the two most recent Go releases, starting with Go 1.27.

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md), and report security issues as described in the [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

resil was inspired by [cenkalti/backoff](https://github.com/cenkalti/backoff), [sony/gobreaker](https://github.com/sony/gobreaker) and [failsafe-go](https://failsafe-go.dev). The gateway pieces follow [Netflix concurrency-limits](https://github.com/Netflix/concurrency-limits), [Finagle](https://twitter.github.io/finagle/) and [Envoy](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/outlier). It is released under the [MIT License](LICENSE).
