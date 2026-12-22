package resil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// Default values used by [Retry] for fields left at zero.
const (
	DefaultAttempts   = 3
	DefaultDelay      = 100 * time.Millisecond
	DefaultMultiplier = 2.0
	DefaultMaxDelay   = 30 * time.Second
)

// NoMaxDelay, as Retry.MaxDelay, lets the wait between attempts grow without
// a cap.
const NoMaxDelay = time.Duration(math.MaxInt64)

// Retry runs an operation again when it fails, waiting longer before each new
// attempt. The zero value is ready to use: three attempts, waiting 100ms and
// then 200ms. A Retry holds no state of its own, so one value can be shared by
// any number of goroutines; a Budget it points to is shared with it.
type Retry struct {
	// Attempts is the total number of attempts, including the first one. One
	// means no retries. Zero means DefaultAttempts.
	Attempts int

	// Delay is the wait before the first retry. Zero means DefaultDelay.
	Delay time.Duration

	// MaxDelay caps the wait between attempts. Zero means DefaultMaxDelay,
	// or Delay if that is longer, so that a zero Retry used with many
	// attempts, or asked for a late [Retry.Backoff], does not wait for hours.
	// Set it to NoMaxDelay for no cap.
	MaxDelay time.Duration

	// Multiplier grows the wait after each retry: Delay, Delay*Multiplier,
	// Delay*Multiplier², and so on. One gives a constant wait. Zero means
	// DefaultMultiplier. It must not be below one.
	Multiplier float64

	// Jitter shortens each wait by a random fraction in [0, Jitter), so that
	// clients that failed together do not retry together. It must be in
	// [0, 1]. Zero disables it.
	Jitter float64

	// Retryable reports whether an error is worth another attempt. When nil,
	// every error is retried except rejections matching [ErrRejected], such as
	// [ErrOpen] and [ErrFull]. Errors wrapped with [Stop] are
	// never retried, whatever Retryable says.
	Retryable func(error) bool

	// WaitFor, when set, chooses the delay before the next attempt after a
	// failed one, overriding [Retry.Backoff] (for example, to honor a server's
	// Retry-After header via [ParseRetryAfter]). Returning ok == false falls
	// back to Backoff(attempt). A negative wait is treated as zero. attempt is
	// the number of the attempt that failed, starting at 1.
	WaitFor func(attempt int, err error) (wait time.Duration, ok bool)

	// OnRetry, when set, is called after a failed attempt and before waiting
	// for the next one. attempt is the number of the attempt that failed,
	// starting at 1. It runs on the caller's goroutine.
	OnRetry func(attempt int, err error, wait time.Duration)

	// Budget, when set, caps retries to a share of recent requests: each
	// call deposits one request, and each retry must withdraw from the
	// budget first. When the budget is spent, the call stops retrying and
	// returns op's last error, as if it had run out of attempts. Share one
	// [RetryBudget] among every Retry that calls the same dependency.
	Budget *RetryBudget
}

// Do calls op until it succeeds, returns an error that should not be retried,
// or runs out of attempts or retry budget, and returns op's last error
// unchanged.
//
// Do stops waiting as soon as ctx is done. If that happens between attempts,
// the returned error matches ctx's error, its cause (see
// [context.WithCancelCause]) and op's last error with [errors.Is]. If ctx
// has already ended, Do returns its cause without calling op. If the Retry's
// fields are invalid, Do returns an error without calling op.
func (r Retry) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := r.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Retry.Do] for operations that return a value. It returns the
// value and error of op's last attempt.
func (r Retry) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	if err := r.Validate(); err != nil {
		var zero T
		return zero, err
	}
	if ctx.Err() != nil {
		var zero T
		return zero, context.Cause(ctx)
	}
	attempts := cmp.Or(r.Attempts, DefaultAttempts)
	if r.Budget != nil {
		r.Budget.Deposit()
	}
	for attempt := 1; ; attempt++ {
		value, err := op(ctx)
		if err == nil || attempt >= attempts || ctx.Err() != nil || !r.retryable(err) {
			return value, err
		}
		if r.Budget != nil && !r.Budget.Withdraw() {
			return value, err
		}
		wait := r.delayFor(attempt, err)
		if r.OnRetry != nil {
			r.OnRetry(attempt, err, wait)
		}
		if !Sleep(ctx, wait) {
			return value, &interruptedError{ctxErr: ctx.Err(), cause: context.Cause(ctx), last: err, attempts: attempt}
		}
	}
}

// Validate reports invalid Retry settings without running an operation.
// A zero Retry is valid and uses the default settings.
func (r Retry) Validate() error {
	var errs []error
	if r.Attempts < 0 {
		errs = append(errs, fmt.Errorf("attempts must not be negative, got %d", r.Attempts))
	}
	if r.Delay < 0 {
		errs = append(errs, fmt.Errorf("delay must not be negative, got %s", r.Delay))
	}
	if r.MaxDelay < 0 {
		errs = append(errs, fmt.Errorf("max delay must not be negative, got %s", r.MaxDelay))
	}
	if r.Multiplier != 0 && !(r.Multiplier >= 1) { // also rejects NaN
		errs = append(errs, fmt.Errorf("multiplier must be at least 1, got %v", r.Multiplier))
	}
	if !(r.Jitter >= 0 && r.Jitter <= 1) {
		errs = append(errs, fmt.Errorf("jitter must be in [0, 1], got %v", r.Jitter))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid retry: %w", errors.Join(errs...))
	}
	return nil
}

func (r Retry) retryable(err error) bool { return worthRetrying(r.Retryable, err) }

func (r Retry) delayFor(attempt int, err error) time.Duration {
	if r.WaitFor != nil {
		if custom, ok := r.WaitFor(attempt, err); ok {
			return max(custom, 0)
		}
	}
	return r.Backoff(attempt)
}

// worthRetrying applies a Retryable setting: errors marked with Stop never
// are, and a nil retryable rejects only rejections.
func worthRetrying(retryable func(error) bool, err error) bool {
	if IsStop(err) {
		return false
	}
	if retryable != nil {
		return retryable(err)
	}
	return !errors.Is(err, ErrRejected)
}

// Backoff returns the delay after the given failed attempt, counting from one.
// Attempts below one use the first delay. The calculation uses Delay, MaxDelay,
// Multiplier and Jitter and does not run an operation or wait.
func (r Retry) Backoff(attempt int) time.Duration {
	return r.wait(max(1, attempt))
}

// wait computes the delay for a positive attempt number.
func (r Retry) wait(attempt int) time.Duration {
	delay := float64(cmp.Or(r.Delay, DefaultDelay))
	delay *= math.Pow(cmp.Or(r.Multiplier, DefaultMultiplier), float64(attempt-1))
	limit := r.MaxDelay
	if limit == 0 {
		limit = max(DefaultMaxDelay, cmp.Or(r.Delay, DefaultDelay))
	}
	delay = min(delay, float64(limit))
	if r.Jitter > 0 {
		delay -= delay * r.Jitter * rand.Float64()
	}
	// The float64 limit can round up past the exact duration.
	if delay >= float64(limit) {
		return limit
	}
	return time.Duration(delay)
}

// Wait sleeps for [Retry.Backoff] of attempt, the number of the failed
// attempt counting from one, and reports whether it slept the whole time:
// false means ctx ended first, or had already ended. It is the wait of
// [Retry.Do] for loops that retry by themselves, such as watches that
// reconnect forever:
//
//	for attempt := 1; ; attempt++ {
//		err := watch(ctx)
//		...
//		if !retry.Wait(ctx, attempt) {
//			return context.Cause(ctx)
//		}
//	}
//
// Wait ignores Attempts, Retryable, OnRetry and Budget, and does not
// validate the Retry; see [Retry.Validate].
func (r Retry) Wait(ctx context.Context, attempt int) bool {
	return Sleep(ctx, r.Backoff(attempt))
}

// Sleep waits for d with a timer and reports whether it slept the whole
// time: false means ctx ended first. With d zero or negative, Sleep returns
// at once and reports whether ctx is still live. Unlike a select on
// [time.After], it releases its timer when ctx ends.
func Sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// interruptedError reports that ctx ended while waiting for the next attempt.
// It matches both the context's error and its cause, which differ for a
// context ended with a custom cause.
type interruptedError struct {
	ctxErr   error
	cause    error
	last     error
	attempts int
}

func (e *interruptedError) Error() string {
	return fmt.Sprintf("resil: %v after %d attempts: %v", e.cause, e.attempts, e.last)
}

func (e *interruptedError) Unwrap() []error {
	// Identity, not errors.Is: a cause that wraps the context's error is
	// still a separate error to match.
	if e.cause == e.ctxErr {
		return []error{e.ctxErr, e.last}
	}
	return []error{e.ctxErr, e.cause, e.last}
}

// Stop marks err as not worth retrying: [Retry] returns it immediately,
// whatever Retry.Retryable says. The returned error has the same message as
// err and matches it with [errors.Is] and [errors.As]. Stop(nil) returns nil.
//
// Use it inside an operation for failures that another attempt cannot fix,
// such as invalid input or a 404 response.
func Stop(err error) error {
	if err == nil {
		return nil
	}
	return &stopError{err: err}
}

// IsStop reports whether err or any error it wraps was marked with [Stop].
func IsStop(err error) bool {
	_, ok := errors.AsType[*stopError](err)
	return ok
}

type stopError struct{ err error }

func (e *stopError) Error() string { return e.err.Error() }
func (e *stopError) Unwrap() error { return e.err }
