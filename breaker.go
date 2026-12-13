package resil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/luminyra/fp"
)

// Default values used by [BreakerConfig] for fields left at zero.
const (
	DefaultFailures = 5
	DefaultCooldown = 30 * time.Second
)

// ErrOpen is returned by a [Breaker] that refuses to run an operation,
// because it is open or because its single half-open probe is already
// running. It matches [ErrRejected], so [Retry] does not retry it by default.
var ErrOpen error = &rejection{"resil: breaker is open"}

// State is the state of a [Breaker].
type State int

const (
	// Closed lets every call through and counts failures.
	Closed State = iota
	// Open rejects every call with ErrOpen until the cooldown has passed.
	Open
	// HalfOpen lets one probe call through: its success closes the breaker,
	// its failure opens it again.
	HalfOpen
)

// String returns "closed", "open" or "half-open".
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return fmt.Sprintf("State(%d)", int(s))
	}
}

// BreakerConfig configures a [Breaker]. The zero value is valid: the breaker
// opens after five consecutive failures and probes again after 30 seconds.
//
// A breaker trips in one of two ways. With Failures, it opens after that many
// failures in a row. With FailureRate and Window, it opens when the share of
// failed calls over the last Window reaches FailureRate. Set one or the other.
type BreakerConfig struct {
	// Failures is the number of consecutive failures that opens the breaker.
	// Zero means DefaultFailures, unless FailureRate is set.
	Failures int

	// FailureRate opens the breaker when the share of failed calls over the
	// last Window reaches it. It must be in (0, 1], and requires Window.
	FailureRate float64

	// Window is the period over which FailureRate is measured. It is split
	// into ten buckets that expire one at a time, so the measured period
	// slides forward in steps of Window/10.
	Window time.Duration

	// MinRequests is the number of calls that must complete within Window
	// before FailureRate is checked, so that a single early failure does not
	// open the breaker. Zero means no minimum. It requires FailureRate.
	MinRequests int

	// Cooldown is how long the breaker stays open before letting a probe
	// through. Zero means DefaultCooldown.
	Cooldown time.Duration

	// IsFailure reports whether an operation's error counts as a failure;
	// errors for which it returns false count as successes. When nil, every
	// error counts. Either way, a call whose own context was cancelled or
	// timed out is not counted at all, when the operation returns the
	// context's error or its cause (see [context.WithCancelCause]): the
	// caller gave up, which says nothing about the dependency. Wrap the operation in a [Timeout] to have slow
	// calls count as failures.
	IsFailure func(error) bool

	// OnStateChange, when set, is called after every state change. It runs
	// on the goroutine that caused the change, after the breaker has
	// released its lock, so calls for concurrent changes may arrive out of
	// order.
	OnStateChange func(from, to State)
}

// Validate reports invalid settings without creating a Breaker. A zero
// BreakerConfig is valid. NewBreaker checks the same.
func (cfg BreakerConfig) Validate() error {
	var errs []error
	if cfg.Failures < 0 {
		errs = append(errs, fmt.Errorf("failures must not be negative, got %d", cfg.Failures))
	}
	if cfg.FailureRate != 0 || cfg.Window != 0 || cfg.MinRequests != 0 {
		if cfg.Failures != 0 {
			errs = append(errs, errors.New("set either failures or failure rate, not both"))
		}
		if !(cfg.FailureRate > 0 && cfg.FailureRate <= 1) { // also rejects NaN
			errs = append(errs, fmt.Errorf("failure rate must be in (0, 1], got %v", cfg.FailureRate))
		}
		if cfg.Window < bucketCount {
			errs = append(errs, fmt.Errorf("failure rate requires a window of at least %dns, got %s", bucketCount, cfg.Window))
		}
		if cfg.MinRequests < 0 {
			errs = append(errs, fmt.Errorf("min requests must not be negative, got %d", cfg.MinRequests))
		}
	}
	if cfg.Cooldown < 0 {
		errs = append(errs, fmt.Errorf("cooldown must not be negative, got %s", cfg.Cooldown))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid breaker config: %w", errors.Join(errs...))
	}
	return nil
}

// Breaker stops calling a dependency that keeps failing, so that callers fail
// fast with [ErrOpen] instead of waiting on it, and the dependency gets time
// to recover. After a cooldown it lets one probe call through to find out
// whether the dependency is back.
//
// A Breaker is safe for concurrent use. Create one with [NewBreaker] per
// dependency, such as one per downstream service, and share it.
type Breaker struct {
	failures      int
	rate          float64
	minRequests   int
	cooldown      time.Duration
	isFailure     func(error) bool
	onStateChange func(from, to State)

	mu         sync.Mutex
	state      State
	generation uint64 // incremented on every state change
	streak     int    // consecutive failures, in Failures mode
	window     *window
	openedAt   time.Time
	probing    bool // a half-open probe is running
}

// NewBreaker returns a closed Breaker, or an error if cfg is invalid.
func NewBreaker(cfg BreakerConfig) (*Breaker, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	b := &Breaker{
		failures:      cfg.Failures,
		rate:          cfg.FailureRate,
		minRequests:   cfg.MinRequests,
		cooldown:      cmp.Or(cfg.Cooldown, DefaultCooldown),
		isFailure:     cfg.IsFailure,
		onStateChange: cfg.OnStateChange,
	}
	if b.rate > 0 {
		b.window = newWindow(cfg.Window)
	} else {
		b.failures = cmp.Or(b.failures, DefaultFailures)
	}
	return b, nil
}

// State returns the breaker's current state. An open breaker whose cooldown
// has passed reports HalfOpen.
func (b *Breaker) State() State {
	b.mu.Lock()
	from, to := b.advance()
	state := b.state
	b.mu.Unlock()
	b.notify(from, to)
	return state
}

// Do runs op if the breaker lets it through, and records the outcome. It
// returns [ErrOpen] without calling op if the breaker is open, or half-open
// with its probe already running; otherwise it returns op's error unchanged.
// If op panics, the panic counts as a failure and is propagated.
func (b *Breaker) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := b.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Breaker.Do] for operations that return a value.
//
// A panic in OnStateChange or IsFailure propagates too, but says nothing
// about the dependency: the call is released without being counted, so a
// half-open breaker lets the next probe through.
func (b *Breaker) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (value T, err error) {
	generation, ok, from, to := b.admit()
	if !ok {
		b.notify(from, to)
		return value, ErrOpen
	}
	// The call is completed exactly once, however Get ends; result says how
	// far it got.
	result := ignored
	defer func() { b.complete(generation, result) }()
	b.notify(from, to)
	result = failure // until op returns, a panic or Goexit in it is a failure
	value, err = op(ctx)
	result = ignored // a panic in IsFailure is not counted
	result = b.classify(ctx, err)
	return value, err
}

type outcome uint8

const (
	success outcome = iota
	failure
	ignored
)

func (b *Breaker) classify(ctx context.Context, err error) outcome {
	switch {
	case err == nil:
		return success
	case canceledBy(ctx, err), errors.Is(err, ErrRejected):
		return ignored
	case b.isFailure != nil && !b.isFailure(err):
		return success
	default:
		return failure
	}
}

// canceledBy reports whether err is ctx ending: ctx is done and err matches
// its error or its cause, as set by [context.WithCancelCause] and returned by
// operations that follow the convention of reporting [context.Cause].
func canceledBy(ctx context.Context, err error) bool {
	ctxErr := ctx.Err()
	return ctxErr != nil && (errors.Is(err, ctxErr) || errors.Is(err, context.Cause(ctx)))
}

// admit reports whether a call may run, the generation it runs in, and the
// state change to notify. The caller notifies, so that a call admitted as the
// half-open probe is already set to complete if OnStateChange panics.
func (b *Breaker) admit() (generation uint64, ok bool, from, to State) {
	b.mu.Lock()
	defer b.mu.Unlock()
	from, to = b.advance()
	ok = true
	switch b.state {
	case Open:
		ok = false
	case HalfOpen:
		ok = !b.probing
		b.probing = true
	}
	return b.generation, ok, from, to
}

// complete records the outcome of a call admitted in the given generation.
// Calls that started before the latest state change are ignored, so that a
// slow call from before the breaker opened cannot affect the next phase.
func (b *Breaker) complete(generation uint64, result outcome) {
	b.mu.Lock()
	var from, to State
	if generation == b.generation {
		from, to = b.record(result)
	}
	b.mu.Unlock()
	b.notify(from, to)
}

// record applies an outcome and returns the state change it caused, if any.
// b.mu must be held.
func (b *Breaker) record(result outcome) (from, to State) {
	if b.state == HalfOpen {
		b.probing = false
		switch result {
		case success:
			return b.setState(Closed)
		case failure:
			return b.setState(Open)
		}
		return Closed, Closed
	}
	if result == ignored {
		return Closed, Closed
	}
	if b.window != nil {
		total, failed := b.window.add(time.Now(), result == failure)
		if result == failure && total >= max(b.minRequests, 1) && float64(failed) >= b.rate*float64(total) {
			return b.setState(Open)
		}
		return Closed, Closed
	}
	if result == success {
		b.streak = 0
		return Closed, Closed
	}
	b.streak++
	if b.streak >= b.failures {
		return b.setState(Open)
	}
	return Closed, Closed
}

// advance moves an open breaker whose cooldown has passed to HalfOpen.
// b.mu must be held.
func (b *Breaker) advance() (from, to State) {
	if b.state == Open && time.Since(b.openedAt) >= b.cooldown {
		return b.setState(HalfOpen)
	}
	return Closed, Closed
}

// setState changes the state and starts a new generation. b.mu must be held.
func (b *Breaker) setState(to State) (State, State) {
	from := b.state
	b.state = to
	b.generation++
	b.streak = 0
	b.probing = false
	switch to {
	case Open:
		b.openedAt = time.Now()
	case Closed:
		if b.window != nil {
			b.window.reset()
		}
	}
	return from, to
}

// notify calls OnStateChange for a change returned by setState. from == to
// means there was no change.
func (b *Breaker) notify(from, to State) {
	if from != to && b.onStateChange != nil {
		b.onStateChange(from, to)
	}
}

const bucketCount = 10

// window counts calls and failures over a sliding period, in bucketCount
// buckets of equal width.
type window struct {
	width   time.Duration
	buckets [bucketCount]struct{ total, failed int }
	head    int                  // index of the bucket for the current period
	start   fp.Option[time.Time] // when the head bucket's period began
	total   int
	failed  int
}

func newWindow(d time.Duration) *window {
	return &window{width: d / bucketCount}
}

// add records one call at now and returns the totals over the window.
func (w *window) add(now time.Time, failed bool) (total, failures int) {
	w.rotate(now)
	b := &w.buckets[w.head]
	b.total++
	w.total++
	if failed {
		b.failed++
		w.failed++
	}
	return w.total, w.failed
}

// rotate expires the buckets whose period ended before now.
func (w *window) rotate(now time.Time) {
	start, ok := w.start.Get()
	if !ok {
		w.start = fp.Some(now)
		return
	}
	elapsed := now.Sub(start) / w.width
	if elapsed <= 0 {
		return
	}
	if elapsed >= bucketCount {
		w.reset()
		w.start = fp.Some(now)
		return
	}
	for range elapsed {
		w.head = (w.head + 1) % bucketCount
		b := &w.buckets[w.head]
		w.total -= b.total
		w.failed -= b.failed
		*b = struct{ total, failed int }{}
	}
	w.start = fp.Some(start.Add(elapsed * w.width))
}

func (w *window) reset() {
	*w = window{width: w.width}
}
