package resil

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrTimeout is matched, with [errors.Is], by the error a [Timeout] returns
// when the operation ran out of time. Such an error also matches
// [context.DeadlineExceeded] when the operation returned the context's error.
var ErrTimeout = errors.New("resil: timed out")

// Timeout limits how long an operation may run. The operation receives a
// context that ends after the duration, and must return when it does: a
// Timeout never abandons a running operation, so it starts no goroutines and
// leaks none.
//
// Unlike a bare [context.WithTimeout], a Timeout tells its own deadline apart
// from the caller's: when it fires, the error matches [ErrTimeout], while the
// caller's cancellation is returned as is. This is what lets a [Retry]
// retry an attempt that took too long, and a [Breaker] count it as a
// failure, without retrying or counting a request the caller gave up on.
type Timeout time.Duration

// Do runs op with a context that ends after t. If op fails after that
// deadline, and the caller's ctx is still running, the returned error matches
// [ErrTimeout] and wraps op's error. If t is not positive, Do returns an
// error without calling op.
func (t Timeout) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := t.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Timeout.Do] for operations that return a value.
func (t Timeout) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	d := time.Duration(t)
	if d <= 0 {
		var zero T
		return zero, fmt.Errorf("resil: timeout must be positive, got %s", d)
	}
	tctx, cancel := context.WithTimeoutCause(ctx, d, ErrTimeout)
	defer cancel()
	value, err := op(tctx)
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(tctx), ErrTimeout) {
		err = &timeoutError{after: d, err: err}
	}
	return value, err
}

type timeoutError struct {
	after time.Duration
	err   error
}

func (e *timeoutError) Error() string {
	return fmt.Sprintf("resil: timed out after %s: %v", e.after, e.err)
}

func (e *timeoutError) Is(target error) bool { return target == ErrTimeout }
func (e *timeoutError) Unwrap() error        { return e.err }
