<img align="right" src="https://images.luminyra.dev/luminyra/github/resil/logo.webp" alt="A spring-return circuit breaker with a coral lever and separated copper contacts." width="96" height="96">

# resil

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/resil.svg)](https://pkg.go.dev/github.com/luminyra/resil)
[![CI](https://github.com/luminyra/resil/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/resil/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/resil)](https://goreportcard.com/report/github.com/luminyra/resil)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

resil keeps your program working when the databases, APIs and services it calls do not: it retries calls that failed for a moment, stops calling a dependency that keeps failing, and gives up on calls that take too long.

It has three building blocks, `Retry`, `Breaker` and `Timeout`, with the same two methods each, and they nest like ordinary function calls.

- **Retries with backoff.** Exponential backoff with a cap and jitter, a zero value that is ready to use, and `Stop` for errors that another attempt cannot fix.
- **Circuit breaking.** Open after N failures in a row or when a failure rate is reached over a sliding window; fail fast with `ErrOpen`; probe once after a cooldown.
- **Timeouts that tell their own deadline apart.** A call that ran out of time matches `ErrTimeout`, so it is retried and counted as a failure, while a request the caller cancelled is neither.
- **Plain Go.** Errors come back unchanged, every call takes a `context.Context`, and `Get` is a Go 1.27 generic method that returns your value.
- **Nothing in the way.** A closed breaker adds 11 ns, a first-try success adds 4 ns, neither allocates, and nothing starts a goroutine.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/resil/cover.webp" alt="A spring-return circuit breaker with separated copper contacts and a timer." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [Performance](#performance) · [API at a glance](#api-at-a-glance)

## When to use it

resil is for code that calls something over the network: HTTP and gRPC clients, database queries, message brokers, third-party APIs. Use `Retry` when failures are usually brief, `Breaker` when a dependency can be down for a while and waiting on it would pile up requests, and `Timeout` when a call can hang.

Only retry operations that are safe to repeat: reads, and writes with an idempotency key. Do not wrap calls to code in the same process; a panic or a bug will not go away on the second attempt. If you need rate limiting, hedged requests or bulkheads as well, consider [failsafe-go](https://failsafe-go.dev), which offers more policies at the cost of a larger API.

## Install

```sh
go get github.com/luminyra/resil
```

## Getting started

The program below calls a service that fails twice before it answers. Copy it into `main.go` and run it with `go run .`:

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
	return User{}, resil.Stop(ErrNotFound)
}
```

For a rule that covers many call sites, use `Retryable` instead:

```go
resil.Retry{Retryable: func(err error) bool { return !errors.Is(err, sql.ErrNoRows) }}
```

### Spread out retries from many clients

When a service restarts, every client that was talking to it fails at once, and would retry at once too. `Jitter` shortens each wait by a random fraction, and `MaxDelay` caps how long a wait can grow:

```go
resil.Retry{Attempts: 8, Delay: 100 * time.Millisecond, MaxDelay: 5 * time.Second, Jitter: 0.5}
```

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
user, err := resil.Timeout(2*time.Second).Get(ctx, func(ctx context.Context) (User, error) {
	return client.FetchUser(ctx, id)
})
```

### Combine all three

Nest them as closures. A retry around a breaker around a timeout gives each attempt its own deadline, counts slow attempts as failures, and stops retrying the moment the breaker opens:

```go
quote, err := retry.Get(ctx, func(ctx context.Context) (Quote, error) {
	return breaker.Get(ctx, func(ctx context.Context) (Quote, error) {
		return resil.Timeout(time.Second).Get(ctx, fetchQuote)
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

**Retry** calls the operation on your goroutine. After a failure it checks, in order: was the error wrapped with `Stop`, are there attempts left, has your context ended, and does `Retryable` (by default: anything but `ErrOpen`) accept the error. It then waits `Delay × Multiplierⁿ⁻¹`, capped by `MaxDelay` and shortened by `Jitter`, on a timer that your context can interrupt. If the context ends during a wait, the returned error matches both the context's error and the last failure.

**Breaker** is a state machine behind one mutex:

| State | Calls | Moves to |
| --- | --- | --- |
| Closed | run and counted | Open, when the failure threshold is reached |
| Open | rejected with `ErrOpen` | Half-open, once `Cooldown` has passed |
| Half-open | one probe runs, the rest are rejected | Closed if the probe succeeds, Open if it fails |

The breaker moves from open to half-open lazily, on the next call or `State`, so it needs no background goroutine. Every state change starts a new generation, and a call that started in an earlier generation is not counted when it finishes, so a slow failure from before the breaker opened cannot reopen it after it has recovered. A panic in the operation counts as a failure and keeps propagating. A call whose own context was cancelled or timed out is not counted at all, because it says nothing about the dependency. The failure rate is measured over ten buckets that expire one at a time, so its memory use is fixed.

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

The figures are the overhead around an operation that returns immediately; a network call takes thousands of times longer. `FailureRate` mode reads the clock on every call, which `Failures` mode does not. A breaker serializes its bookkeeping through one lock, so under heavy concurrency use one breaker per dependency rather than one for everything. `Timeout` costs what `context.WithTimeout` costs, and a retry allocates its timer only when it has to wait.

## API at a glance

| Task | API |
| --- | --- |
| Retry with backoff | `Retry{...}.Do`, `Retry{...}.Get` |
| Never retry an error | `Stop(err)`, `Retry.Retryable` |
| Create a circuit breaker | `NewBreaker(BreakerConfig)` |
| Call through a breaker | `Breaker.Do`, `Breaker.Get`, `Breaker.State` |
| Limit a call's duration | `Timeout(d).Do`, `Timeout(d).Get` |
| Errors to check | `ErrOpen`, `ErrTimeout` |

The [Go package reference](https://pkg.go.dev/github.com/luminyra/resil) documents the API. The programs in [`examples/`](examples) show [retries with backoff and Stop](examples/retry/main.go), [a breaker opening and recovering](examples/breaker/main.go), and [all three combined](examples/combined/main.go).

## Versioning

resil follows [semantic versioning](https://semver.org). Until v1.0.0, a minor release may change the API; every change is listed in the [changelog](CHANGELOG.md). It supports the two most recent Go releases, starting with Go 1.27.

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md), and report security issues as described in the [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

resil was inspired by [cenkalti/backoff](https://github.com/cenkalti/backoff), [sony/gobreaker](https://github.com/sony/gobreaker) and [failsafe-go](https://failsafe-go.dev). It is released under the [MIT License](LICENSE).
