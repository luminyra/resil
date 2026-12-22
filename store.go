package resil

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// StoreFailure says what a [SharedLimiter] or a [Bans] does while its shared
// store cannot be reached: when a call to the store fails or takes longer
// than the configured StoreTimeout.
type StoreFailure int

const (
	// FailLocal falls back to state kept in the process: each process
	// enforces limits and records bans on its own until the store answers
	// again. With N processes, up to N times a shared limit is admitted
	// meanwhile. It is the zero value.
	FailLocal StoreFailure = iota

	// FailOpen admits every call while the store is down, and reports keys
	// as banned only if this process already knew of the ban.
	FailOpen

	// FailClosed rejects every call while the store is down, with an error
	// that matches [ErrRejected] and wraps the store's error, and reports
	// every key as banned.
	FailClosed
)

// String returns "local", "open" or "closed".
func (f StoreFailure) String() string {
	switch f {
	case FailLocal:
		return "local"
	case FailOpen:
		return "open"
	case FailClosed:
		return "closed"
	default:
		return fmt.Sprintf("StoreFailure(%d)", int(f))
	}
}

// MarshalText writes the form String returns.
func (f StoreFailure) MarshalText() ([]byte, error) {
	if f < FailLocal || f > FailClosed {
		return nil, fmt.Errorf("resil: invalid store failure policy %d", int(f))
	}
	return []byte(f.String()), nil
}

// UnmarshalText reads "local", "open" or "closed", so that the policy can
// sit in a configuration file.
func (f *StoreFailure) UnmarshalText(text []byte) error {
	switch strings.ToLower(strings.TrimSpace(string(text))) {
	case "local", "":
		*f = FailLocal
	case "open":
		*f = FailOpen
	case "closed":
		*f = FailClosed
	default:
		return fmt.Errorf("resil: store failure policy must be local, open or closed, got %q", text)
	}
	return nil
}

func (f StoreFailure) validate() error {
	if f < FailLocal || f > FailClosed {
		return fmt.Errorf("store failure policy must be FailLocal, FailOpen or FailClosed, got %d", int(f))
	}
	return nil
}

// ErrStoreConflict is returned by a [BanStore] whose record changed since
// the revision the caller read. [Bans] reads the record again and retries.
var ErrStoreConflict = errors.New("resil: store record changed concurrently")

// storeError is a rejection under FailClosed: it matches ErrRejected and
// wraps the store's error.
type storeError struct{ err error }

func (e *storeError) Error() string        { return "resil: store unavailable: " + e.err.Error() }
func (e *storeError) Unwrap() error        { return e.err }
func (e *storeError) Is(target error) bool { return target == ErrRejected }

// Defaults shared by SharedLimiter and Bans.
const (
	// DefaultStoreTimeout bounds each call to a shared store.
	DefaultStoreTimeout = 100 * time.Millisecond

	// DefaultMaxKeys is how many keys a SharedLimiter or a Bans keeps
	// local state for.
	DefaultMaxKeys = 100_000

	// storeFailures store errors in a row make a SharedLimiter or Bans skip
	// the store for storeCooldown, so that callers do not each wait
	// StoreTimeout while it is down.
	storeFailures = 3
	storeCooldown = time.Second
)

// errStoreSkipped is the error of a store call skipped after repeated
// failures.
var errStoreSkipped = errors.New("resil: store skipped after repeated failures")

// errStoreTimeout is the cause of the context of a store call that ran out
// of time, so that a store that reports context.Cause says which deadline
// passed. It matches context.DeadlineExceeded.
var errStoreTimeout = fmt.Errorf("resil: store call timed out: %w", context.DeadlineExceeded)

// storeGuard calls a shared store with a timeout behind a breaker.
type storeGuard struct {
	breaker *Breaker
	timeout time.Duration
	onError func(error)
}

func newStoreGuard(timeout time.Duration, onError func(error)) *storeGuard {
	b, _ := NewBreaker(BreakerConfig{
		Failures:  storeFailures,
		Cooldown:  storeCooldown,
		IsFailure: func(err error) bool { return !errors.Is(err, ErrStoreConflict) },
	})
	if timeout == 0 {
		timeout = DefaultStoreTimeout
	}
	return &storeGuard{breaker: b, timeout: timeout, onError: onError}
}

// do runs op against the store. It returns the cause of ctx if ctx has
// ended, op's error otherwise, after reporting it to onError unless it is a
// conflict.
func (g *storeGuard) do(ctx context.Context, op func(context.Context) error) error {
	err := g.breaker.Do(ctx, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeoutCause(ctx, g.timeout, errStoreTimeout)
		defer cancel()
		return op(ctx)
	})
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if errors.Is(err, ErrOpen) {
		return errStoreSkipped
	}
	if !errors.Is(err, ErrStoreConflict) && g.onError != nil {
		g.onError(err)
	}
	return err
}

// storeKey returns the store key for a caller's key under name: name, a
// colon and the key, or digestKey of the key if it is longer than
// MaxKeyBytes, so that a key taken from a request costs bounded space in the
// store however long it is, or if it is not valid UTF-8 or holds a NUL, which
// PostgreSQL refuses in text: a few such keys must not pass for an outage of
// the store, which every key would feel.
func storeKey(name, key string) string {
	if len(key) > MaxKeyBytes || !utf8.ValidString(key) || strings.IndexByte(key, 0) >= 0 {
		key = digestKey(key)
	}
	return name + ":" + key
}
