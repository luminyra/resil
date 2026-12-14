package resil

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/conc"
)

// ErrRejected is matched by every error with which a building block refuses
// to run an operation: [ErrOpen] from a [Breaker], [ErrFull] from a
// [Bulkhead], [ErrLimited] from a [Limiter] and [ErrOverloaded] from an
// [AdaptiveLimiter] or a [Shedder]. A rejection says nothing about the
// dependency itself, so [Retry] does not retry it by default and a Breaker
// does not count it.
var ErrRejected = errors.New("resil: rejected")

// ErrFull is returned by a [Bulkhead] whose slots are all taken, at once or
// after BulkheadConfig.MaxWait. It matches [ErrRejected].
var ErrFull error = &rejection{"resil: bulkhead is full"}

// rejection is an error that matches ErrRejected.
type rejection struct{ msg string }

func (e *rejection) Error() string        { return e.msg }
func (e *rejection) Is(target error) bool { return target == ErrRejected }

// BulkheadConfig configures a [Bulkhead].
type BulkheadConfig struct {
	// MaxConcurrent is the maximum number of operations running at once. It
	// must be positive.
	MaxConcurrent int

	// MaxWait is how long a call may wait for a free slot before it is
	// rejected with ErrFull. Waiting calls get slots in arrival order. Zero
	// rejects a call at once when every slot is taken.
	MaxWait time.Duration
}

// Validate reports invalid settings without creating a Bulkhead.
// NewBulkhead checks the same.
func (cfg BulkheadConfig) Validate() error {
	var errs []error
	if cfg.MaxConcurrent <= 0 {
		errs = append(errs, fmt.Errorf("max concurrent must be positive, got %d", cfg.MaxConcurrent))
	}
	if cfg.MaxWait < 0 {
		errs = append(errs, fmt.Errorf("max wait must not be negative, got %s", cfg.MaxWait))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid bulkhead config: %w", errors.Join(errs...))
	}
	return nil
}

// Bulkhead limits how many operations run against a dependency at once, so
// that a slow dependency ties up a bounded number of goroutines and
// connections instead of all of them. Calls beyond the limit wait up to
// MaxWait for a slot, then fail fast with [ErrFull].
//
// A Bulkhead is safe for concurrent use. Create one with [NewBulkhead] per
// dependency and share it.
type Bulkhead struct {
	slots   *conc.Semaphore
	maxWait time.Duration
}

// NewBulkhead returns a Bulkhead, or an error if cfg is invalid.
func NewBulkhead(cfg BulkheadConfig) (*Bulkhead, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Bulkhead{slots: conc.NewSemaphore(int64(cfg.MaxConcurrent)), maxWait: cfg.MaxWait}, nil
}

// Do runs op once a slot is free and returns its error unchanged. It returns
// [ErrFull] without calling op if no slot frees up in time, or the cause of
// ctx without calling op if ctx has ended or ends while the call is waiting. The slot is released when op
// returns, panics or calls [runtime.Goexit].
func (b *Bulkhead) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := b.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Bulkhead.Do] for operations that return a value.
func (b *Bulkhead) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	if err := b.acquire(ctx); err != nil {
		var zero T
		return zero, err
	}
	defer b.slots.Release(1)
	return op(ctx)
}

func (b *Bulkhead) acquire(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if b.slots.TryAcquire(1) {
		return nil
	}
	if b.maxWait == 0 {
		return ErrFull
	}
	// The semaphore reports the cause of the context that ended the wait:
	// ErrFull when MaxWait passed, or the caller's own cause.
	wait, cancel := context.WithTimeoutCause(ctx, b.maxWait, ErrFull)
	defer cancel()
	return b.slots.Acquire(wait, 1)
}
