# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
