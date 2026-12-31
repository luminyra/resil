package resil

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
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
// Rejections from [Breaker.Do], [Breaker.Get] and [Breaker.Allow] wrap ErrOpen
// in an [*OpenError] carrying the breaker state and remaining cooldown.
var ErrOpen error = &rejection{"resil: breaker is open"}

// OpenError is returned by a [Breaker] when it refuses a call. It wraps
// [ErrOpen] (and therefore matches both [ErrOpen] and [ErrRejected] with
// [errors.Is]) and reports the breaker state and suggested time to wait until
// the next probe.
type OpenError struct {
	State      State
	RetryAfter time.Duration
}

func (e *OpenError) Error() string { return ErrOpen.Error() }
func (e *OpenError) Unwrap() error { return ErrOpen }

// Outcome classifies how a completed call counts toward a [Breaker].
type Outcome uint8

const (
	// OutcomeSuccess counts the call as a healthy response from the dependency.
	OutcomeSuccess Outcome = iota
	// OutcomeFailure counts the call as a dependency failure.
	OutcomeFailure
	// OutcomeIgnore excludes the call from breaker statistics (for example,
	// caller cancellations or upstream rate limits). An ignored half-open
	// probe releases the probe slot without closing or reopening the breaker.
	OutcomeIgnore
)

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

	// Classify is the three-state alternative to IsFailure: it classifies a
	// non-nil error as [OutcomeSuccess], [OutcomeFailure], or [OutcomeIgnore]
	// (which neither succeeds nor fails the breaker, e.g. upstream 429 rate
	// limits). Set either IsFailure or Classify, not both. Context
	// cancellations and [ErrRejected] are always ignored before Classify runs.
	Classify func(error) Outcome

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
	if cfg.IsFailure != nil && cfg.Classify != nil {
		errs = append(errs, errors.New("set either isFailure or classify, not both"))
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
	classifyFn    func(error) Outcome
	onStateChange func(from, to State)

	mu         sync.Mutex
	state      State
	generation uint64 // incremented on every state change
	streak     int    // consecutive failures, in Failures mode
	window     *window
	openedAt   time.Time
	probing    bool      // a half-open probe is running
	probedAt   time.Time // when it began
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
		classifyFn:    cfg.Classify,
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

// BreakerPermit is an admitted call on a [Breaker], obtained from
// [Breaker.Allow]. Only the first call to Record, Success, Failure or Ignore
// takes effect, even across copies. The zero BreakerPermit ignores all four.
type BreakerPermit struct {
	b          *Breaker
	generation uint64
	done       *atomic.Bool
}

// Record finishes the admitted call with the given outcome.
func (p BreakerPermit) Record(o Outcome) {
	if p.b == nil || p.done.Swap(true) {
		return
	}
	p.b.complete(p.generation, o)
}

// Success finishes the admitted call as a success.
func (p BreakerPermit) Success() { p.Record(OutcomeSuccess) }

// Failure finishes the admitted call as a failure.
func (p BreakerPermit) Failure() { p.Record(OutcomeFailure) }

// Ignore finishes the admitted call without counting it toward breaker state.
func (p BreakerPermit) Ignore() { p.Record(OutcomeIgnore) }

// Allow checks whether a call may run against the dependency without wrapping
// it in a function, for streaming or manual lifecycles. If the breaker is open
// or a half-open probe began less than Cooldown ago and still runs, Allow returns a zero
// [BreakerPermit] and an [*OpenError] matching [ErrOpen]. Otherwise it returns
// a BreakerPermit that the caller must finish once.
func (b *Breaker) Allow() (BreakerPermit, error) {
	generation, ok, from, to, openErr := b.admit()
	if !ok {
		b.notify(from, to)
		return BreakerPermit{}, openErr
	}
	p := BreakerPermit{b: b, generation: generation, done: new(atomic.Bool)}
	notified := false
	defer func() {
		if !notified {
			p.Ignore()
		}
	}()
	b.notify(from, to)
	notified = true
	return p, nil
}

// Do runs op if the breaker lets it through, and records the outcome. It
// returns an [*OpenError] matching [ErrOpen] without calling op if the breaker
// is open, or half-open with a probe running that began less than Cooldown
// ago; otherwise it returns
// op's error unchanged. If op panics, the panic counts as a failure and is
// propagated.
func (b *Breaker) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := b.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Breaker.Do] for operations that return a value.
//
// A panic in OnStateChange, IsFailure or Classify propagates too, but says
// nothing about the dependency: the call is released without being counted,
// so a half-open breaker lets the next probe through.
func (b *Breaker) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (value T, err error) {
	generation, ok, from, to, openErr := b.admit()
	if !ok {
		b.notify(from, to)
		return value, openErr
	}
	// The call is completed exactly once, however Get ends; result says how
	// far it got.
	result := OutcomeIgnore
	defer func() { b.complete(generation, result) }()
	b.notify(from, to)
	result = OutcomeFailure // until op returns, a panic or Goexit in it is a failure
	value, err = op(ctx)
	result = OutcomeIgnore // a panic in IsFailure/Classify is not counted
	result = b.classify(ctx, err)
	return value, err
}

func (b *Breaker) classify(ctx context.Context, err error) Outcome {
	switch {
	case err == nil:
		return OutcomeSuccess
	case canceledBy(ctx, err), errors.Is(err, ErrRejected):
		return OutcomeIgnore
	case b.classifyFn != nil:
		return b.classifyFn(err)
	case b.isFailure != nil && !b.isFailure(err):
		return OutcomeSuccess
	default:
		return OutcomeFailure
	}
}

// canceledBy reports whether err is ctx ending: ctx is done and err matches
// its error or its cause, as set by [context.WithCancelCause] and returned by
// operations that follow the convention of reporting [context.Cause].
func canceledBy(ctx context.Context, err error) bool {
	ctxErr := ctx.Err()
	return ctxErr != nil && (errors.Is(err, ctxErr) || errors.Is(err, context.Cause(ctx)))
}

// admit reports whether a call may run, the generation it runs in, the state
// change to notify, and the rejection error when not admitted. The caller
// notifies, so that a call admitted as the half-open probe is already set to
// complete if OnStateChange panics.
func (b *Breaker) admit() (generation uint64, ok bool, from, to State, openErr *OpenError) {
	b.mu.Lock()
	defer b.mu.Unlock()
	from, to = b.advance()
	switch b.state {
	case Open:
		remaining := max(b.cooldown-time.Since(b.openedAt), 0)
		return b.generation, false, from, to, &OpenError{State: Open, RetryAfter: remaining}
	case HalfOpen:
		// A probe may take long for reasons of its own, such as a stream.
		// Others need not wait for it longer than for the first one.
		if left := b.cooldown - time.Since(b.probedAt); b.probing && left > 0 {
			return b.generation, false, from, to, &OpenError{State: HalfOpen, RetryAfter: left}
		}
		b.probing, b.probedAt = true, time.Now()
	}
	return b.generation, true, from, to, nil
}

// complete records the outcome of a call admitted in the given generation.
// Calls that started before the latest state change are ignored, so that a
// slow call from before the breaker opened cannot affect the next phase.
func (b *Breaker) complete(generation uint64, result Outcome) {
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
func (b *Breaker) record(result Outcome) (from, to State) {
	if b.state == HalfOpen {
		b.probing = false
		switch result {
		case OutcomeSuccess:
			return b.setState(Closed)
		case OutcomeFailure:
			return b.setState(Open)
		}
		return Closed, Closed
	}
	if result != OutcomeSuccess && result != OutcomeFailure {
		return Closed, Closed
	}
	if b.window != nil {
		total, failed := b.window.add(time.Now(), result == OutcomeFailure)
		if result == OutcomeFailure && total >= max(b.minRequests, 1) && float64(failed) >= b.rate*float64(total) {
			return b.setState(Open)
		}
		return Closed, Closed
	}
	if result == OutcomeSuccess {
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
