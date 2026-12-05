package resil

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// ErrLimited is returned by a [Limiter] that has no token for a call, at once
// or because the wait for one would exceed LimiterConfig.MaxWait. It matches
// [ErrRejected].
var ErrLimited error = &rejection{"resil: rate limit exceeded"}

// LimiterConfig configures a [Limiter].
type LimiterConfig struct {
	// Rate is how many calls may start per Per on average. It must be
	// positive.
	Rate float64

	// Per is the period Rate is measured over. Zero means one second, so
	// Rate is in calls per second; set it to time.Minute for "100 calls a
	// minute".
	Per time.Duration

	// Burst is how many calls may start at once after a quiet period: the
	// capacity of the token bucket. A new Limiter starts with a full bucket.
	// Zero means 1.
	Burst int

	// MaxWait is how long a call may wait for a token before it is rejected
	// with ErrLimited. Waiting calls get tokens in arrival order, and a call
	// whose wait would exceed MaxWait is rejected at once rather than after
	// waiting. Zero rejects a call at once when the bucket is empty.
	MaxWait time.Duration
}

func (cfg LimiterConfig) validate() error {
	var errs []error
	if !(cfg.Rate > 0) || math.IsInf(cfg.Rate, 1) {
		errs = append(errs, fmt.Errorf("rate must be positive and finite, got %v", cfg.Rate))
	}
	if cfg.Per < 0 {
		errs = append(errs, fmt.Errorf("per must not be negative, got %s", cfg.Per))
	}
	if cfg.Burst < 0 {
		errs = append(errs, fmt.Errorf("burst must not be negative, got %d", cfg.Burst))
	}
	if cfg.MaxWait < 0 {
		errs = append(errs, fmt.Errorf("max wait must not be negative, got %s", cfg.MaxWait))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid limiter config: %w", errors.Join(errs...))
	}
	return nil
}

// Limiter limits how often operations start against a dependency, with a
// token bucket: tokens are added at a steady rate up to Burst, and every call
// takes one. Use it to stay within a quota, such as an API that allows 100
// requests a second. Calls beyond the rate wait up to MaxWait for a token,
// then fail fast with [ErrLimited].
//
// A Limiter limits how often calls start, not how many run at once; a
// [Bulkhead] does that. A Limiter is safe for concurrent use. Create one with
// [NewLimiter] per quota and share it.
type Limiter struct {
	interval time.Duration // time to add one token
	limit    time.Duration // interval × burst: how far ahead calls may book
	maxWait  time.Duration

	mu  sync.Mutex
	tat time.Time // when the bucket will be full again, given the calls so far
}

// NewLimiter returns a Limiter with a full bucket, or an error if cfg is
// invalid. Rates above one call per nanosecond are treated as one per
// nanosecond.
func NewLimiter(cfg LimiterConfig) (*Limiter, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	interval := max(time.Duration(math.Round(float64(cmpOr(cfg.Per, time.Second))/cfg.Rate)), 1)
	burst := time.Duration(cmpOr(cfg.Burst, 1))
	limit := time.Duration(math.MaxInt64)
	if burst <= limit/interval {
		limit = interval * burst
	}
	return &Limiter{interval: interval, limit: limit, maxWait: cfg.MaxWait}, nil
}

// Do runs op once a token is available and returns its error unchanged. It
// returns [ErrLimited] without calling op if no token would be available
// within MaxWait, or the cause of ctx without calling op if ctx has ended or
// ends while the call is waiting; a call that gives up returns its token.
func (l *Limiter) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := l.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Limiter.Do] for operations that return a value.
func (l *Limiter) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	if err := l.wait(ctx); err != nil {
		var zero T
		return zero, err
	}
	return op(ctx)
}

// Allow takes a token and reports true if one is available now, without
// waiting. It reports false while other calls are waiting for tokens, so it
// never jumps the queue. Use it where the operation is not a function call,
// such as in an HTTP middleware that answers 429 when Allow is false.
func (l *Limiter) Allow() bool {
	_, ok := l.reserve(0)
	return ok
}

func (l *Limiter) wait(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	d, ok := l.reserve(l.maxWait)
	if !ok {
		return ErrLimited
	}
	if d == 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		l.refund()
		return context.Cause(ctx)
	}
}

// reserve books the next token and returns how long the caller must wait
// until it is due. It books nothing and reports false if that wait would
// exceed maxWait.
//
// The bucket is kept as a single time, tat, at which it will be full again
// (the generic cell rate algorithm): each call moves tat one interval later,
// and a call may go ahead once tat is at most limit ahead of now. Calls that
// wait therefore get tokens in the order they booked them.
func (l *Limiter) reserve(maxWait time.Duration) (time.Duration, bool) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	tat := l.tat
	if tat.Before(now) {
		tat = now
	}
	tat = tat.Add(l.interval)
	d := max(tat.Sub(now)-l.limit, 0)
	if d > maxWait {
		return 0, false
	}
	l.tat = tat
	return d, true
}

// refund returns the token of a call that gave up waiting.
func (l *Limiter) refund() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tat = l.tat.Add(-l.interval)
}
