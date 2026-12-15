package resil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ErrOverloaded is returned by an [AdaptiveLimiter] whose concurrency limit
// is reached and by a [Shedder] that finds the process overloaded. It
// matches [ErrRejected].
var ErrOverloaded error = &rejection{"resil: overloaded"}

// AdaptiveLimiterConfig configures an [AdaptiveLimiter]. The zero value is
// valid: the limit starts at 20 and moves between 1 and 1,000.
type AdaptiveLimiterConfig struct {
	// InitialLimit is the limit before any latency has been measured. Zero
	// means 20, or MinLimit or MaxLimit if 20 is outside them.
	InitialLimit int

	// MinLimit is the lowest the limit goes. Zero means 1.
	MinLimit int

	// MaxLimit is the highest the limit goes. Zero means 1,000.
	MaxLimit int

	// Window is how often the limit is updated, from the average latency of
	// the calls that finished in that time. A window with fewer than ten
	// calls is extended until it has ten. Zero means one second.
	Window time.Duration

	// Tolerance is how much slower than its long-term average the
	// dependency may get before the limit shrinks: 1.5 tolerates 50%. It
	// must be at least 1. Zero means 1.5.
	Tolerance float64

	// Smoothing is the weight of each new estimate against the current
	// limit, in (0, 1]: lower values move the limit more slowly. Zero means
	// 0.2.
	Smoothing float64

	// QueueSize is how many calls the limit may grow by per update while
	// latency stays within Tolerance. Zero means 4.
	QueueSize int
}

// adaptiveDefaults are the values used for fields left at zero; they are
// those of Netflix's Gradient2Limit, except for MinLimit and MaxLimit.
var adaptiveDefaults = AdaptiveLimiterConfig{
	InitialLimit: 20,
	MinLimit:     1,
	MaxLimit:     1000,
	Window:       time.Second,
	Tolerance:    1.5,
	Smoothing:    0.2,
	QueueSize:    4,
}

const (
	adaptiveMinSamples = 10  // calls a window needs before it updates the limit
	adaptiveLongWindow = 600 // windows averaged into the long-term latency
	adaptiveWarmup     = 10  // windows averaged evenly before the long-term average turns exponential
)

// withDefaults fills in zero fields.
func (cfg AdaptiveLimiterConfig) withDefaults() AdaptiveLimiterConfig {
	d := adaptiveDefaults
	cfg.MinLimit = cmp.Or(cfg.MinLimit, d.MinLimit)
	cfg.MaxLimit = cmp.Or(cfg.MaxLimit, d.MaxLimit)
	if cfg.InitialLimit == 0 {
		cfg.InitialLimit = min(max(d.InitialLimit, cfg.MinLimit), cfg.MaxLimit)
	}
	cfg.Window = cmp.Or(cfg.Window, d.Window)
	cfg.Tolerance = cmp.Or(cfg.Tolerance, d.Tolerance)
	cfg.Smoothing = cmp.Or(cfg.Smoothing, d.Smoothing)
	cfg.QueueSize = cmp.Or(cfg.QueueSize, d.QueueSize)
	return cfg
}

// Validate reports invalid settings without creating an AdaptiveLimiter. A
// zero AdaptiveLimiterConfig is valid. NewAdaptiveLimiter checks the same.
func (cfg AdaptiveLimiterConfig) Validate() error {
	var errs []error
	for _, f := range []struct {
		name  string
		value int
	}{{"initial limit", cfg.InitialLimit}, {"min limit", cfg.MinLimit}, {"max limit", cfg.MaxLimit}, {"queue size", cfg.QueueSize}} {
		if f.value < 0 {
			errs = append(errs, fmt.Errorf("%s must not be negative, got %d", f.name, f.value))
		}
	}
	if cfg.Window < 0 {
		errs = append(errs, fmt.Errorf("window must not be negative, got %s", cfg.Window))
	}
	if cfg.Tolerance != 0 && (!(cfg.Tolerance >= 1) || math.IsInf(cfg.Tolerance, 1)) {
		errs = append(errs, fmt.Errorf("tolerance must be at least 1 and finite, got %v", cfg.Tolerance))
	}
	if !(cfg.Smoothing >= 0 && cfg.Smoothing <= 1) {
		errs = append(errs, fmt.Errorf("smoothing must be in (0, 1], got %v", cfg.Smoothing))
	}
	if len(errs) == 0 {
		d := cfg.withDefaults()
		if d.MinLimit > d.MaxLimit {
			errs = append(errs, fmt.Errorf("min limit %d is above max limit %d", d.MinLimit, d.MaxLimit))
		} else if d.InitialLimit < d.MinLimit || d.InitialLimit > d.MaxLimit {
			errs = append(errs, fmt.Errorf("initial limit %d is outside [%d, %d]", d.InitialLimit, d.MinLimit, d.MaxLimit))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid adaptive limiter config: %w", errors.Join(errs...))
	}
	return nil
}

// AdaptiveLimiter caps how many calls run at once, like a [Bulkhead], but
// finds the cap itself from the latency it observes: while calls are as fast
// as usual the limit grows, and when they slow down, a sign that the
// dependency is queueing work, it shrinks. Calls beyond the limit fail fast
// with [ErrOverloaded].
//
// It implements the Gradient2 algorithm of Netflix's concurrency-limits
// library: once per Window it compares the window's average latency with a
// long-term average and scales the limit by their ratio.
//
// Use [AdaptiveLimiter.Do] or [AdaptiveLimiter.Get] around a call, or
// [AdaptiveLimiter.Acquire] where there is no function to wrap. An
// AdaptiveLimiter is safe for concurrent use. Create one with
// [NewAdaptiveLimiter] per dependency, or one in front of your own server,
// and share it.
type AdaptiveLimiter struct {
	start time.Time

	limit    atomic.Int64
	inflight atomic.Int64
	peak     atomic.Int64 // most calls in flight during the current window
	rttSum   atomic.Int64 // nanoseconds, of calls finished in the current window
	samples  atomic.Int64
	windowAt atomic.Int64 // when the current window started, in nanoseconds since start

	mu        sync.Mutex // held while updating the limit
	cfg       AdaptiveLimiterConfig
	estimate  float64 // the limit before rounding
	longRtt   float64 // long-term average latency, in nanoseconds
	longCount int     // windows averaged into longRtt, up to adaptiveWarmup
}

// NewAdaptiveLimiter returns an AdaptiveLimiter, or an error if cfg is
// invalid.
func NewAdaptiveLimiter(cfg AdaptiveLimiterConfig) (*AdaptiveLimiter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	l := &AdaptiveLimiter{start: time.Now(), cfg: cfg, estimate: float64(cfg.InitialLimit)}
	l.limit.Store(int64(cfg.InitialLimit))
	return l, nil
}

// Limit returns the current limit on calls in flight.
func (l *AdaptiveLimiter) Limit() int { return int(l.limit.Load()) }

// Inflight returns how many calls are in flight.
func (l *AdaptiveLimiter) Inflight() int { return int(l.inflight.Load()) }

// Permit is a slot in an [AdaptiveLimiter], taken with
// [AdaptiveLimiter.Acquire]. Only the first Done or Ignore releases it, even across copies.
// The zero Permit, returned when Acquire fails, ignores both.
type Permit struct {
	released *atomic.Bool
	l        *AdaptiveLimiter
	start    int64
}

// Acquire takes a slot and reports true if fewer calls than the limit are in
// flight, or reports false at once if the limit is reached. Release the
// returned Permit when the call ends.
func (l *AdaptiveLimiter) Acquire() (Permit, bool) {
	for {
		n := l.inflight.Load()
		if n >= l.limit.Load() {
			return Permit{}, false
		}
		if l.inflight.CompareAndSwap(n, n+1) {
			storeMax(&l.peak, n+1)
			return Permit{l: l, start: l.now(), released: new(atomic.Bool)}, true
		}
	}
}

// Done releases the slot and records how long the call took. Use it for
// every call that reached the dependency, whether it succeeded or failed: a
// call that failed slowly, such as with a timeout, is what tells the limiter
// the dependency is overloaded.
func (p Permit) Done() {
	l := p.l
	if l == nil || p.released.Swap(true) {
		return
	}
	now := l.now()
	l.inflight.Add(-1)
	l.rttSum.Add(max(now-p.start, 1))
	l.samples.Add(1)
	if now-l.windowAt.Load() >= int64(l.cfg.Window) {
		l.update(now)
	}
}

// Ignore releases the slot without recording the call, for calls whose
// latency says nothing about the dependency, such as one the caller
// cancelled or one rejected before it was sent.
func (p Permit) Ignore() {
	if p.l != nil && !p.released.Swap(true) {
		p.l.inflight.Add(-1)
	}
}

// Do runs op if a slot is free and returns its error unchanged, or returns
// [ErrOverloaded] without calling op if the limit is reached, or the cause
// of ctx without calling op if ctx has ended. op's latency is recorded unless
// op panicked, returned a rejection matching [ErrRejected], or returned the
// error or cause of its context after the caller's ctx ended.
func (l *AdaptiveLimiter) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := l.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [AdaptiveLimiter.Do] for operations that return a value.
func (l *AdaptiveLimiter) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (value T, err error) {
	if ctx.Err() != nil {
		return value, context.Cause(ctx)
	}
	permit, ok := l.Acquire()
	if !ok {
		return value, ErrOverloaded
	}
	record := false
	defer func() {
		if record {
			permit.Done()
		} else {
			permit.Ignore()
		}
	}()
	value, err = op(ctx)
	record = err == nil || !(canceledBy(ctx, err) || errors.Is(err, ErrRejected))
	return value, err
}

// update ends the current window, if it has enough samples and no other
// goroutine is ending it, and applies Gradient2 to its average latency.
func (l *AdaptiveLimiter) update(now int64) {
	if !l.mu.TryLock() {
		return
	}
	defer l.mu.Unlock()
	if now-l.windowAt.Load() < int64(l.cfg.Window) || l.samples.Load() < adaptiveMinSamples {
		return
	}
	samples := l.samples.Swap(0)
	sum := l.rttSum.Swap(0)
	peak := l.peak.Swap(l.inflight.Load())
	l.windowAt.Store(now)
	if samples <= 0 || sum <= 0 {
		return
	}
	l.apply(float64(sum)/float64(samples), int(peak))
}

// apply moves the limit for a window with the given average latency and
// peak calls in flight. l.mu must be held.
func (l *AdaptiveLimiter) apply(shortRtt float64, peak int) {
	// The long-term average starts as a plain mean, then decays
	// exponentially over adaptiveLongWindow windows.
	if l.longCount < adaptiveWarmup {
		l.longCount++
		l.longRtt += (shortRtt - l.longRtt) / float64(l.longCount)
	} else {
		factor := 2.0 / (adaptiveLongWindow + 1)
		l.longRtt += (shortRtt - l.longRtt) * factor
	}
	// After a long overload the long-term average is far above the
	// present latency; bring it down faster so that the limit can grow.
	if l.longRtt/shortRtt > 2 {
		l.longRtt *= 0.95
	}
	// A limit that was never approached has not been tested; keep it.
	if float64(peak) < l.estimate/2 {
		return
	}
	gradient := max(0.5, min(1, l.cfg.Tolerance*l.longRtt/shortRtt))
	next := l.estimate*gradient + float64(l.cfg.QueueSize)
	next = l.estimate*(1-l.cfg.Smoothing) + next*l.cfg.Smoothing
	l.estimate = max(float64(l.cfg.MinLimit), min(float64(l.cfg.MaxLimit), next))
	l.limit.Store(int64(l.estimate))
}

func (l *AdaptiveLimiter) now() int64 { return int64(time.Since(l.start)) }

// storeMax raises v to n if n is larger.
func storeMax(v *atomic.Int64, n int64) {
	for {
		old := v.Load()
		if n <= old || v.CompareAndSwap(old, n) {
			return
		}
	}
}
