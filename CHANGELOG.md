# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.3] - 2027-01-01

Released as `v0.8.3`.

### Fixed

- `Breaker`: a half-open breaker lets another probe through when the last one still runs after `Cooldown`. A long probe, such as a stream or a slow upload, kept a breaker from closing for as long as it ran.

## [0.8.2, nats 0.1.3, redis 0.2.2] - 2026-12-29

Released as `v0.8.2`, `nats/v0.1.3`, `redis/v0.2.2`.

### Dependencies

- [`resil`](https://github.com/luminyra/resil/compare/v0.8.1...v0.8.2) updates its Go module dependencies, including `conc v0.6.0`.
- [`nats`](https://github.com/luminyra/resil/compare/nats/v0.1.2...nats/v0.1.3) updates its Go module dependencies, including `resil v0.8.1`.
- [`redis`](https://github.com/luminyra/resil/compare/redis/v0.2.1...redis/v0.2.2) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.

## [nats 0.1.2] - 2026-12-27

Released as `nats/v0.1.2`.

### Changed

- nats: the conflict check uses `errors.AsType`. No behavior change.

## [0.8.1] - 2026-12-23

Released as `v0.8.1`.

### Fixed

- `SharedLimiter`: a call for a new key no longer races with a call that moves another key to the next window. The new key could forget the other one's state as if it were unused.

## [0.8.0] - 2026-12-23

Released as `v0.8.0`.

### Added

- `Retry.WaitFor` lets a failed attempt override `Retry.Backoff` with a per-error delay (for example, from an HTTP `Retry-After` header parsed with `ParseRetryAfter`), falling back to `Backoff` when it returns `false`.
- `BreakerConfig.Classify` classifies non-nil errors into three `Outcome` values (`OutcomeSuccess`, `OutcomeFailure`, `OutcomeIgnore`), so rate limits or other neutral errors neither trip the breaker nor dilute its failure rate.
- `Breaker.Allow` returns a `BreakerPermit` (`Success`, `Failure`, `Ignore`, `Record`) for callers with manual or streaming lifecycles that cannot wrap a closure in `Do`/`Get`.
- `OpenError` wraps `ErrOpen` (still matching `ErrOpen` and `ErrRejected` via `errors.Is`) and carries the breaker's `State` and remaining `RetryAfter` cooldown.

## [0.7.2] - 2026-12-22

Released as `v0.7.2`.

### Security

- `SharedLimiter` and `Bans` store a key that is not valid UTF-8 or contains a NUL byte as a digest. PostgreSQL refuses such text, so a client that sent a few of them opened the store's breaker and put every key under the `Failure` policy: unlimited with `FailOpen`, rejected with `FailClosed`.

### Fixed

- `Limiter.Do` and `KeyedLimiter.Do` give the token of a call that gave up waiting back only if no later call has booked one since. The refund used to move new calls onto the times that waiting calls already held, so that more than `Burst` calls could start at once.
- `Bans` passes `OnBan` the caller's key rather than the digest stored for keys longer than 64 bytes.

## [0.7.1] - 2026-12-20

Released as `v0.7.1`.

### Fixed

- `Shedder` adds up the CPU time available sample by sample instead of multiplying the time since start by the current `GOMAXPROCS`. Since Go 1.25 the runtime changes `GOMAXPROCS` when a container's CPU limit changes: a lower value froze the shedding state until the old total was caught up, and a higher one pulled the average towards zero.
- `Shedder` on Linux measures usage against the cgroup CPU limit when it is lower than `GOMAXPROCS`. Go rounds a fractional limit up to at least 2, so in a container limited to one CPU or less the default 0.9 threshold could never be reached.
- `KeyedLimiter` no longer refunds the token of a call that gave up waiting to a new bucket for the same key, made after its own bucket was evicted.
- `Hedge.Do` and `Hedge.Get` return the cause of an already ended context without calling the operation, like the other building blocks.
- Store calls made by `SharedLimiter` and `Bans` time out with a cause, `resil: store call timed out`, which still matches `context.DeadlineExceeded`.

### Changed

- `make tidy` and `make vet` also cover the `internal/integration` module.

## [redis 0.2.1, nats 0.1.1] - 2026-12-19

Released as `redis/v0.2.1`, `nats/v0.1.1`.

### Changed

- redis and nats require resil v0.7.0, and redis veto v0.3.2.

## [0.7.0] - 2026-12-18

Released as `v0.7.0`.

### Added

- `Retry.Wait(ctx, attempt) bool` sleeps `Retry.Backoff(attempt)` on a timer and reports false when the context ends first, for loops that retry by themselves, such as watches that reconnect forever.
- `Sleep(ctx, d) bool` waits for a duration on a timer, released when the context ends, and reports whether it slept the whole time. `Retry`, `Limiter`, `KeyedLimiter` and `Bans` wait with it.
- `ParseRetryAfter(value, now) (time.Duration, bool)` parses a Retry-After header per RFC 9110: delay-seconds as plain ASCII digits only, so signs, fractions and units are rejected; IMF-fixdate, RFC 850 and asctime dates; a past date gives a zero wait; a delay too long for a `time.Duration` is capped rather than overflowing. No other limit is applied.

## [0.6.2] - 2026-12-18

Released as `v0.6.2`.

### Changed

- `Timeout` recognizes its own timeout cause with `errors.Is` rather than `==`; behavior is unchanged.

## [redis 0.2.0] - 2026-12-16

Released as `redis/v0.2.0`.

### Changed

- redis: `Config` carries `toml` tags instead of `yaml` tags, so services load it from TOML files with `github.com/luminyra/codec/toml` and `conf`.

## [0.6.1] - 2026-12-15

Released as `v0.6.1`.

- Make adaptive permits release their slot and record a latency sample at most once, even across copies.

## [0.6.0] - 2026-12-15

Released as `v0.6.0`.

### Added

- `SQLCounterStore.WithHook` returns a copy of the store that reports each statement, as a `SQLStatement` with cask's `Op`, `Table` and `SQL` fields, to a `SQLHook`, so a cask hook such as `obs/otelcask`'s can trace the statements that go straight to `database/sql`.

## [redis 0.1.0] - 2026-12-15

Released as `redis/v0.1.0`.

### Added

- `resil/redis`, a module of its own: `NewCounterStore` keeps a `SharedLimiter`'s counters in Redis, or a server that speaks its protocol, through a `go-redis` client. An add is one transaction, and counters expire by themselves. `Open` makes the store and its client from a `Config`, a section of a configuration file.

## [0.5.0] - 2026-12-14

Released as `v0.5.0` and `nats/v0.1.0`.

### Added

- `RetryBudget` caps retries to a share of recent requests (20% plus 10 a second over 10 seconds by default), as in Finagle, so that retries cannot multiply the load on a failing dependency. Use it alone with `Deposit` and `Withdraw`, or set it as the new `Retry.Budget` field; a `Retry` whose budget is spent returns the last error as if it had run out of attempts.
- `AdaptiveLimiter` caps calls in flight at a limit it adjusts from observed latency, with Netflix's Gradient2 algorithm. It has `Do` and `Get`, and `Acquire` returns a `Permit` to release with `Done` or `Ignore` where there is no function to wrap. Taking and releasing a slot do not lock or allocate.
- `Shedder` rejects work while the process's CPU usage, sampled from getrusage on Unix systems and from `runtime/metrics` elsewhere, and smoothed with an exponentially weighted moving average, is above a threshold. `Allow` is one atomic load; `Close` stops the sampling goroutine.
- `ErrOverloaded`, returned by `AdaptiveLimiter` and `Shedder`. It matches `ErrRejected`, so `Retry` does not retry it and `Breaker` does not count it.
- `PeakEWMA` tracks an endpoint's latency for load balancers as a lock-free peak exponentially weighted moving average that decays with time, as in Finagle and Linkerd.
- `OutlierDetector[K]` ejects endpoints after consecutive failures or a failure rate, for a time that doubles with each ejection up to a cap, and never more than a share of endpoints at once, following Envoy's outlier detection. Balancers query it with `Ejected`.
- `SharedLimiter` limits calls per key across every process that shares a `CounterStore`, with `Do`, `Get` and `Allow`: `Limit` calls per `Window`, counted as a sliding window approximated from two fixed-window counters, so each call is at most one atomic add in the store. `Batch` books several calls per round trip at the cost of some unused calls when several processes share a key, and keys over their limit are rejected without a round trip. `NewMemoryCounterStore` keeps the counters in the process.
- `Bans` bans keys after `Threshold` violations within `Window`, for escalating durations from a `Ladder` (1m, 30m, 60m by default), forgiving one step per `Forgive` period. It has `Violation`, `Ban`, `Unban`, `Banned`, `Do` and `Get`, keeps its records in a `BanStore` with compare-and-set writes, caches what it reads for `CacheTTL`, and with `Watch` on a `BanWatcher` keeps every active ban in the process. `NewMemoryBanStore` keeps the records in the process.
- `StoreFailure` (`FailLocal`, `FailOpen`, `FailClosed`) sets what a `SharedLimiter` or `Bans` does while its store cannot be reached, after `StoreTimeout` (100 ms by default); after three failures in a row the store is skipped for a second. It reads and writes `local`, `open` and `closed`.
- `ErrBanned`, which matches `ErrRejected`, and `ErrStoreConflict` for `BanStore` implementations.
- `SQLCounterStore` implements `CounterStore` on a `database/sql` table, for PostgreSQL and SQLite 3.35 or later: `Add` is one upsert with `RETURNING` that starts a counter over once its `expires_ms` has passed, `Load` ignores expired rows, and `DeleteExpired` removes them for a periodic job. `NewSQLCounterStore` takes a table name, optionally schema-qualified and validated (`DefaultCounterTable` is `resil_counters`), and `Schema` and `CreateTable` give its DDL. It adds no dependency; `make integration` also runs it against SQLite and a `postgres:16` container from the separate `internal/integration` module.
- The `github.com/luminyra/resil/nats` module implements `CounterStore` on a JetStream counter stream (NATS Server 2.12, one publish with `Nats-Incr` per add) and `BanStore` and `BanWatcher` on a JetStream key-value bucket with per-key TTLs (NATS Server 2.11). `make integration` tests it against a `nats:2.12` container.

## [0.4.0] - 2026-12-14

Released as `v0.4.0`.

### Added

- `LimiterConfig` reads and writes a text form, `60/1m burst=30 wait=100ms`, for configuration files and environment variables, and prints in it. Its `Validate` reports each bad setting, so github.com/luminyra/conf rejects a bad limit when it loads the configuration.
- `KeyedLimiter` gives each key, such as a client address or an account, its own token bucket, for limiting the requests a server accepts per caller. It remembers a bounded number of keys, forgetting refilled buckets first. Keys longer than `MaxKeyBytes` (64) are stored as their SHA-256 digest, so a key taken from a request costs bounded memory however long it is.
- `Hedge.Retryable` decides which failures are worth another call, like `Retry.Retryable`.
- `DefaultMaxDelay` (30 seconds) and `NoMaxDelay` for `Retry.MaxDelay`.
- `BreakerConfig.Validate`, `BulkheadConfig.Validate` and `Hedge.Validate` check settings without creating the building block, like `Retry.Validate`.

### Changed

- **Behavior change:** a `Retry` with `MaxDelay` left at zero now caps each wait at `DefaultMaxDelay` (30 seconds), or at `Delay` if that is longer, instead of letting it grow without bound. This matters to callers that use many attempts or compute `Retry.Backoff` for a growing attempt count, such as a loop that retries forever. Set `MaxDelay: resil.NoMaxDelay` to keep the old behavior.
- **Behavior change:** `Hedge` no longer starts the next call at once after a failure wrapped with `Stop` or matching `ErrRejected` (such as `ErrOpen` from a breaker inside the hedge); it cancels the other calls and returns that error. `Hedge.Retryable` changes which errors end the hedge.
- `Retry.Do` and `Retry.Get` return the cause of an already ended context without running the operation, like `Limiter` and `Bulkhead`.
- `Limiter` and `KeyedLimiter` reject a call with `ErrLimited` at once, booking nothing, when the wait for its token would outlast its context's deadline, so a call that cannot succeed no longer delays the calls behind it.
- `LimiterConfig.Validate` rejects a bucket that takes more than about 73 years to refill (`Per / Rate × Burst`), such as from a mistyped rate, which overflowed the nanosecond arithmetic and stopped limiting.

### Fixed

- `Breaker` no longer counts a call as failed when the caller's context was cancelled with a custom cause (`context.WithCancelCause`) and the operation returned that cause. Before, one such cancellation could open a breaker set to `Failures: 1`.
- When the context ends between attempts, the error from `Retry` matches the context's cause as well as its error and the last failure, and its message shows the cause.

## [0.3.1] - 2026-12-09

### Added

- `Retry.Validate` checks retry settings before an operation is run.

## [0.3.0] - 2026-12-09

### Changed

- Use `fp` for the failure-rate window internally. The public API and behavior are unchanged.

### Added

- `Retry.Backoff` returns the delay after a failed attempt for external retry schedulers.
- `IsStop` detects errors marked with `Stop`, including wrapped and joined errors.

## [0.2.0] - 2026-12-05

### Added

- `Limiter`, a token-bucket rate limiter with `Rate`, `Per`, `Burst` and an optional `MaxWait` queue in arrival order. It fails fast with `ErrLimited` when no token would be available in time, gives the token back when a waiting caller gives up, and offers `Allow` for callers with no function to wrap.
- `ErrLimited`, which matches `ErrRejected`, so `Retry` does not retry it and `Breaker` does not count it.

## [0.1.1] - 2026-12-01

### Fixed

- `Bulkhead.Do` and `Bulkhead.Get` return the cause of an already ended context without running the operation, even when a slot is free.
- The `Hedge` documentation states that `Do` waits for the calls it cancels, so an operation must return promptly when its context ends.

## [0.1.0] - 2026-11-26

### Added

- `Retry` with exponential backoff, a delay cap, jitter, a `Retryable` filter and an `OnRetry` hook; its zero value is ready to use.
- `Stop` marks an error as not worth retrying.
- `Breaker`, a circuit breaker that opens after consecutive failures or on a failure rate over a sliding window, fails fast with `ErrOpen`, and probes once after a cooldown.
- `Bulkhead`, which caps the calls running at once with an optional `MaxWait` queue, and fails fast with `ErrFull`.
- `ErrRejected`, matched by `ErrOpen` and `ErrFull`. `Retry` does not retry rejections by default, and `Breaker` does not count them.
- `Hedge`, which starts a backup call after a delay, up to `Attempts` calls, returns the first success and waits for the cancelled calls; a call's panic reaches the caller as a `conc.Panic`.
- A panic in `OnStateChange` or `IsFailure` no longer leaves a half-open `Breaker` rejecting every later probe: the call is released without being counted.
- `Timeout`, which limits an operation's duration and reports `ErrTimeout` when its own deadline fires.
- `Do` and `Get` on all five; `Get` is a Go 1.27 generic method.
- Benchmarks (`make bench`).
- A Makefile with the development tasks (`make help`).
- Requires Go 1.27 or later. Depends on `github.com/luminyra/conc`.
