# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `Retry` with exponential backoff, a delay cap, jitter, a `Retryable` filter and an `OnRetry` hook; its zero value is ready to use.
- `Stop` marks an error as not worth retrying.
- `Breaker`, a circuit breaker that opens after consecutive failures or on a failure rate over a sliding window, fails fast with `ErrOpen`, and probes once after a cooldown.
- `Timeout`, which limits an operation's duration and reports `ErrTimeout` when its own deadline fires.
- `Do` and `Get` on all three; `Get` is a Go 1.27 generic method.
- Benchmarks (`make bench`).
- A Makefile with the development tasks (`make help`).
- Requires Go 1.27 or later.
