package resil

import (
	"cmp"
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
	// whose wait would exceed MaxWait, or end after its context's deadline,
	// is rejected at once rather than after waiting, so that it does not
	// hold back the calls behind it. Zero rejects a call at once when the
	// bucket is empty.
	MaxWait time.Duration
}

// Validate reports every invalid setting, so that github.com/luminyra/conf
// rejects a bad configuration when it loads. NewLimiter and
// NewKeyedLimiter check the same.
func (cfg LimiterConfig) Validate() error {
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
	if len(errs) == 0 {
		// The bucket arithmetic is in nanoseconds; a bucket that takes
		// centuries to refill, such as from a mistyped rate, would overflow.
		refill := float64(cmp.Or(cfg.Per, time.Second)) / cfg.Rate * float64(max(cfg.Burst, 1))
		if refill > float64(maxRefill) {
			errs = append(errs, fmt.Errorf("per / rate × burst, the time to refill the bucket, must be at most %s", maxRefill))
		}
	}
	return errors.Join(errs...)
}

// maxRefill is the longest time a bucket may take to refill, about 73 years:
// a quarter of the longest Duration, which leaves room for MaxWait.
const maxRefill = time.Duration(math.MaxInt64 / 4)

// validate wraps Validate's error for the constructors.
func (cfg LimiterConfig) validate() error {
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("resil: invalid limiter config: %w", err)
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
	rate    rate
	maxWait time.Duration

	mu  sync.Mutex
	tat time.Time // when the bucket will be full again, given the calls so far
}

// rate holds the token bucket arithmetic shared by Limiter and KeyedLimiter.
type rate struct {
	interval time.Duration // time to add one token
	limit    time.Duration // interval × burst: how far ahead calls may book
}

func newRate(cfg LimiterConfig) rate {
	interval := max(time.Duration(math.Round(float64(cmp.Or(cfg.Per, time.Second))/cfg.Rate)), 1)
	burst := time.Duration(cmp.Or(cfg.Burst, 1))
	limit := time.Duration(math.MaxInt64)
	if burst <= limit/interval {
		limit = interval * burst
	}
	return rate{interval: interval, limit: limit}
}

// book takes the next token from a bucket that is full again at tat. It
// returns the bucket's new tat and how long the caller must wait for the
// token, or false, leaving the bucket alone, if that wait would exceed
// maxWait.
//
// The bucket is kept as a single time, tat, at which it will be full again
// (the generic cell rate algorithm): each call moves tat one interval later,
// and a call may go ahead once tat is at most limit ahead of now. Calls that
// wait therefore get tokens in the order they booked them.
func (r rate) book(tat, now time.Time, maxWait time.Duration) (time.Time, time.Duration, bool) {
	if tat.Before(now) {
		tat = now
	}
	tat = tat.Add(r.interval)
	d := max(tat.Sub(now)-r.limit, 0)
	if d > maxWait {
		return time.Time{}, 0, false
	}
	return tat, d, true
}

// refund returns the tat of a bucket at tat after the call that booked it to
// booked gave up. The token goes back only while no later call has booked:
// moving tat back past calls that still wait would give new calls the slots
// those hold, and start more than burst at once.
func (r rate) refund(tat, booked time.Time) time.Time {
	if tat.Equal(booked) {
		return tat.Add(-r.interval)
	}
	return tat
}

// NewLimiter returns a Limiter with a full bucket, or an error if cfg is
// invalid. Rates above one call per nanosecond are treated as one per
// nanosecond.
func NewLimiter(cfg LimiterConfig) (*Limiter, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Limiter{rate: newRate(cfg), maxWait: cfg.MaxWait}, nil
}

// Do runs op once a token is available and returns its error unchanged. It
// returns [ErrLimited] without calling op if no token would be available
// within MaxWait or before ctx's deadline, or the cause of ctx without calling op if ctx has ended or
// ends while the call is waiting. A call that gives up returns its token,
// unless calls behind it have booked theirs: they keep the times they were
// given.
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
	_, _, ok := l.reserve(0)
	return ok
}

func (l *Limiter) wait(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	booked, d, ok := l.reserve(waitLimit(ctx, l.maxWait))
	if !ok {
		return ErrLimited
	}
	if d == 0 {
		return nil
	}
	if !Sleep(ctx, d) {
		l.refund(booked)
		return context.Cause(ctx)
	}
	return nil
}

// waitLimit returns how long a call may wait for a token: maxWait, or less
// if ctx has a deadline sooner. A call that would wait past its deadline
// books nothing, so it does not delay the calls behind it.
func waitLimit(ctx context.Context, maxWait time.Duration) time.Duration {
	if maxWait == 0 {
		return 0
	}
	if deadline, ok := ctx.Deadline(); ok {
		return min(maxWait, max(time.Until(deadline), 0))
	}
	return maxWait
}

// reserve books the next token and returns the bucket's tat with it, for
// refund, and how long the caller must wait until it is due. It books nothing and reports false if that wait would
// exceed maxWait.
func (l *Limiter) reserve(maxWait time.Duration) (time.Time, time.Duration, bool) {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	tat, d, ok := l.rate.book(l.tat, now, maxWait)
	if ok {
		l.tat = tat
	}
	return tat, d, ok
}

// refund returns the token of a call that gave up waiting and had moved tat
// to booked.
func (l *Limiter) refund(booked time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tat = l.rate.refund(l.tat, booked)
}
