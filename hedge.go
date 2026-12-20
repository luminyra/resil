package resil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/conc"
)

// DefaultHedgeAttempts is the number of attempts a [Hedge] makes when
// Attempts is zero: the first call and one backup.
const DefaultHedgeAttempts = 2

// Hedge sends a backup call when an operation is slow, and uses whichever
// call succeeds first. It cuts the tail latency of reads from a dependency
// whose replicas are sometimes slow. Only hedge operations that are safe to
// run more than once at the same time.
//
// The zero value is not usable: Delay must be set.
type Hedge struct {
	// Delay is how long to wait for a call before starting the next one. It
	// must be positive. The dependency's 95th percentile latency is a good
	// starting point.
	Delay time.Duration

	// Attempts is the maximum number of calls, including the first. Zero
	// means DefaultHedgeAttempts. It must not be negative.
	Attempts int

	// Retryable reports whether a failed call is worth another one. When it
	// returns false, the hedge stops: the other calls are cancelled and the
	// error is returned. When nil, every error is worth another call except
	// rejections matching [ErrRejected], such as [ErrOpen] from a Breaker
	// inside the hedge. Errors wrapped with [Stop] always stop the hedge,
	// whatever Retryable says.
	Retryable func(error) bool
}

// Validate reports invalid Hedge settings without running an operation.
// Do and Get check the same.
func (h Hedge) Validate() error {
	var errs []error
	if h.Delay <= 0 {
		errs = append(errs, fmt.Errorf("delay must be positive, got %s", h.Delay))
	}
	if h.Attempts < 0 {
		errs = append(errs, fmt.Errorf("attempts must not be negative, got %d", h.Attempts))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid hedge: %w", errors.Join(errs...))
	}
	return nil
}

// Do runs op, starts another call each time Delay passes without a success,
// up to Attempts calls, and returns nil as soon as one call succeeds. The
// other calls are then cancelled, and Do returns once they have finished, so
// that no goroutine outlives it and no panic is lost. op must therefore
// return promptly when its context ends: a slow call that ignores it holds
// Do back and cancels the latency that hedging saves. If
// every call fails, Do returns the error of the last one to finish. When a
// call fails while no other is running, the next one starts at once, unless
// its error is not worth another call (see Hedge.Retryable): then Do
// cancels the other calls and returns that error.
//
// If ctx has already ended, Do returns its cause without calling op.
//
// Each call runs on its own goroutine with a context that ends when the
// hedge is done. If a call panics, the other calls are cancelled and Do
// re-panics with a [conc.Panic] holding the original value and stack once
// they have finished. A call that calls [runtime.Goexit] fails with
// [conc.ErrGoexit].
func (h Hedge) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := h.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Hedge.Do] for operations that return a value. It returns the
// value of the call that succeeded.
func (h Hedge) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	if err := h.Validate(); err != nil {
		var zero T
		return zero, err
	}
	if ctx.Err() != nil {
		var zero T
		return zero, context.Cause(ctx)
	}
	type outcome struct {
		value T
		err   error
		panic *conc.Panic
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	limit := cmp.Or(h.Attempts, DefaultHedgeAttempts)
	results := make(chan outcome, limit) // calls never block on sending
	started, running := 0, 0
	start := func() {
		started++
		running++
		go func() {
			var o outcome
			conc.Run(func() error {
				var err error
				o.value, err = op(ctx)
				return err
			}, func(err error, p *conc.Panic) {
				o.err, o.panic = err, p
				results <- o
			})
		}()
	}
	// finish cancels the calls still running and waits for them. A panic
	// is never dropped: the first one wins over any result.
	finish := func(o outcome) (T, error) {
		cancel()
		for ; running > 0; running-- {
			if late := <-results; late.panic != nil && o.panic == nil {
				o = late
			}
		}
		if o.panic != nil {
			panic(*o.panic)
		}
		return o.value, o.err
	}

	start()
	timer := time.NewTimer(h.Delay)
	defer timer.Stop()
	var last outcome
	for running > 0 {
		select {
		case <-timer.C:
			if started < limit && ctx.Err() == nil {
				start()
				timer.Reset(h.Delay)
			}
		case o := <-results:
			running--
			if o.err == nil || o.panic != nil {
				return finish(o)
			}
			if !h.retryable(o.err) {
				return finish(o)
			}
			last = o
			if running == 0 && started < limit && ctx.Err() == nil {
				start() // nothing left to wait for
				timer.Reset(h.Delay)
			}
		}
	}
	return last.value, last.err
}

func (h Hedge) retryable(err error) bool { return worthRetrying(h.Retryable, err) }
