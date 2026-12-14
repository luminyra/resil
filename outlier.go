package resil

import (
	"cmp"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Default values used by [OutlierConfig] for fields left at zero, as in
// Envoy's outlier detection.
const (
	DefaultConsecutiveFailures = 5
	DefaultOutlierInterval     = 10 * time.Second
	DefaultBaseEjection        = 30 * time.Second
	DefaultMaxEjection         = 300 * time.Second
	DefaultMaxEjectedFraction  = 0.1
)

// OutlierConfig configures an [OutlierDetector] for keys of type K. The zero
// value is valid: a key is ejected after five failures in a row, for 30
// seconds the first time, and no more than 10% of keys are ejected at once.
//
// A key is ejected in one of two ways, which may be combined. With
// ConsecutiveFailures, after that many failures in a row. With FailureRate,
// when the share of failed calls over the last Interval reaches it.
type OutlierConfig[K comparable] struct {
	// ConsecutiveFailures is the number of failures in a row that ejects a
	// key. Zero means DefaultConsecutiveFailures, unless FailureRate is set.
	ConsecutiveFailures int

	// FailureRate ejects a key when the share of its calls that failed over
	// the last Interval reaches it. It must be in (0, 1].
	FailureRate float64

	// MinRequests is the number of calls a key must have within Interval
	// before FailureRate is checked. Zero means no minimum. It requires
	// FailureRate.
	MinRequests int

	// Interval is the period over which FailureRate is measured, and the
	// time a key must stay healthy for each step its ejection time takes
	// back down. Zero means DefaultOutlierInterval.
	Interval time.Duration

	// BaseEjection is how long a key is ejected the first time. Each
	// further ejection doubles it, up to MaxEjection. Zero means
	// DefaultBaseEjection.
	BaseEjection time.Duration

	// MaxEjection caps how long a key is ejected. Zero means
	// DefaultMaxEjection, or BaseEjection if that is longer.
	MaxEjection time.Duration

	// MaxEjectedFraction caps the share of keys ejected at once: a key is
	// ejected only while fewer than this share are. It must be in (0, 1].
	// Zero means DefaultMaxEjectedFraction. As in Envoy, the first ejection
	// is always allowed, so a single key can be ejected.
	MaxEjectedFraction float64

	// OnEject, when set, is called after a key is ejected, with how long it
	// is ejected for. It runs on the goroutine that recorded the failure.
	OnEject func(key K, d time.Duration)
}

// Validate reports invalid settings without creating an OutlierDetector. A
// zero OutlierConfig is valid. NewOutlierDetector checks the same.
func (cfg OutlierConfig[K]) Validate() error {
	var errs []error
	if cfg.ConsecutiveFailures < 0 {
		errs = append(errs, fmt.Errorf("consecutive failures must not be negative, got %d", cfg.ConsecutiveFailures))
	}
	if cfg.FailureRate != 0 || cfg.MinRequests != 0 {
		if !(cfg.FailureRate > 0 && cfg.FailureRate <= 1) {
			errs = append(errs, fmt.Errorf("failure rate must be in (0, 1], got %v", cfg.FailureRate))
		}
		if cfg.MinRequests < 0 {
			errs = append(errs, fmt.Errorf("min requests must not be negative, got %d", cfg.MinRequests))
		}
	}
	if cfg.Interval != 0 && cfg.Interval < bucketCount {
		errs = append(errs, fmt.Errorf("interval must be at least %dns, got %s", bucketCount, cfg.Interval))
	}
	if cfg.BaseEjection < 0 {
		errs = append(errs, fmt.Errorf("base ejection must not be negative, got %s", cfg.BaseEjection))
	}
	if cfg.MaxEjection < 0 {
		errs = append(errs, fmt.Errorf("max ejection must not be negative, got %s", cfg.MaxEjection))
	}
	if !(cfg.MaxEjectedFraction >= 0 && cfg.MaxEjectedFraction <= 1) {
		errs = append(errs, fmt.Errorf("max ejected fraction must be in (0, 1], got %v", cfg.MaxEjectedFraction))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid outlier config: %w", errors.Join(errs...))
	}
	return nil
}

// OutlierDetector watches the outcome of calls to each of a set of
// endpoints, such as the instances of a service behind a load balancer, and
// ejects the endpoints that keep failing for a while, so that the balancer
// sends their traffic to the others. It follows the semantics of Envoy's
// passive outlier detection: an endpoint is ejected after consecutive
// failures or a failure rate, for a time that doubles with each ejection,
// and only while few enough endpoints are ejected already.
//
// The detector does not route anything itself: record each call with
// [OutlierDetector.Success] or [OutlierDetector.Failure], and have the
// balancer skip keys for which [OutlierDetector.Ejected] reports true. An
// ejected key returns by itself once its time is up; nothing runs in the
// background.
//
// An OutlierDetector is safe for concurrent use. Create one with
// [NewOutlierDetector] per set of endpoints.
type OutlierDetector[K comparable] struct {
	consecutive int
	rate        float64
	minRequests int
	interval    time.Duration
	base        time.Duration
	maxEjection time.Duration
	maxFraction float64
	onEject     func(key K, d time.Duration)
	start       time.Time

	mu    sync.RWMutex
	keys  map[K]*endpoint
	eject sync.Mutex // serializes ejection decisions, so the cap holds
}

// endpoint is the state of one key.
type endpoint struct {
	until atomic.Int64 // end of the current ejection, in nanoseconds since start; zero if not ejected

	mu        sync.Mutex
	streak    int     // consecutive failures
	window    *window // calls over the last interval, with FailureRate
	ejections int     // ejections that have not yet healed
	returned  int64   // when the last ejection ended
}

// NewOutlierDetector returns an OutlierDetector with no keys, or an error if
// cfg is invalid.
func NewOutlierDetector[K comparable](cfg OutlierConfig[K]) (*OutlierDetector[K], error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	d := &OutlierDetector[K]{
		consecutive: cfg.ConsecutiveFailures,
		rate:        cfg.FailureRate,
		minRequests: cfg.MinRequests,
		interval:    cmp.Or(cfg.Interval, DefaultOutlierInterval),
		base:        cmp.Or(cfg.BaseEjection, DefaultBaseEjection),
		maxFraction: cmp.Or(cfg.MaxEjectedFraction, DefaultMaxEjectedFraction),
		onEject:     cfg.OnEject,
		start:       time.Now(),
		keys:        make(map[K]*endpoint),
	}
	d.maxEjection = cfg.MaxEjection
	if d.maxEjection == 0 {
		d.maxEjection = max(DefaultMaxEjection, d.base)
	}
	if d.rate == 0 {
		d.consecutive = cmp.Or(d.consecutive, DefaultConsecutiveFailures)
	}
	return d, nil
}

// Add starts tracking key. Keys are also added by their first Success or
// Failure, but adding every endpoint up front makes MaxEjectedFraction a
// share of all of them rather than of those that have been called.
func (d *OutlierDetector[K]) Add(key K) { d.endpoint(key) }

// Remove stops tracking key, such as when the endpoint leaves the service.
func (d *OutlierDetector[K]) Remove(key K) {
	d.mu.Lock()
	delete(d.keys, key)
	d.mu.Unlock()
}

// Len returns the number of keys tracked.
func (d *OutlierDetector[K]) Len() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.keys)
}

// Ejected reports whether key is ejected now. It reports false for a key
// that is not tracked.
func (d *OutlierDetector[K]) Ejected(key K) bool {
	d.mu.RLock()
	ep := d.keys[key]
	d.mu.RUnlock()
	if ep == nil {
		return false
	}
	until := ep.until.Load()
	return until != 0 && d.now() < until
}

// Success records a call to key that succeeded.
func (d *OutlierDetector[K]) Success(key K) { d.record(key, false) }

// Failure records a call to key that failed, and ejects key if that makes it
// an outlier and the ejection cap allows. Count only failures that point at
// the endpoint, such as connection errors and 5xx responses, not errors in
// the request or rejections by the caller's own breaker or limiter.
func (d *OutlierDetector[K]) Failure(key K) { d.record(key, true) }

func (d *OutlierDetector[K]) record(key K, failed bool) {
	ep := d.endpoint(key)
	ep.mu.Lock()
	now, read := int64(0), false
	if until := ep.until.Load(); until != 0 {
		now, read = d.now(), true
		if now < until {
			// Calls that were in flight when the key was ejected say
			// nothing new.
			ep.mu.Unlock()
			return
		}
		ep.until.Store(0)
		ep.returned = until
		ep.reset()
	}
	outlier := false
	if failed {
		ep.streak++
		outlier = d.consecutive > 0 && ep.streak >= d.consecutive
	} else {
		ep.streak = 0
	}
	if ep.window != nil {
		if !read {
			now = d.now()
		}
		total, failures := ep.window.add(d.start.Add(time.Duration(now)), failed)
		if failed && total >= max(d.minRequests, 1) && float64(failures) >= d.rate*float64(total) {
			outlier = true
		}
	}
	ep.mu.Unlock()
	if outlier {
		d.tryEject(key, ep)
	}
}

// tryEject ejects ep if the cap allows and no other goroutine has done so.
func (d *OutlierDetector[K]) tryEject(key K, ep *endpoint) {
	d.eject.Lock()
	now := d.now()
	d.mu.RLock()
	ejected := 0
	for _, other := range d.keys {
		if other.until.Load() > now {
			ejected++
		}
	}
	total := len(d.keys)
	d.mu.RUnlock()
	if float64(ejected) >= d.maxFraction*float64(total) {
		d.eject.Unlock()
		return
	}
	ep.mu.Lock()
	if ep.until.Load() != 0 {
		ep.mu.Unlock()
		d.eject.Unlock()
		return
	}
	// Each Interval the key stayed healthy since its last ejection takes
	// one doubling back off.
	if ep.ejections > 0 {
		healed := (now - ep.returned) / int64(d.interval)
		ep.ejections = int(max(0, int64(ep.ejections)-healed))
	}
	ep.ejections++
	dur := d.ejection(ep.ejections)
	ep.until.Store(now + int64(dur))
	ep.reset()
	ep.mu.Unlock()
	d.eject.Unlock()
	if d.onEject != nil {
		d.onEject(key, dur)
	}
}

// ejection returns how long the nth ejection lasts: BaseEjection doubled
// n-1 times, capped by MaxEjection.
func (d *OutlierDetector[K]) ejection(n int) time.Duration {
	dur := min(d.base, d.maxEjection)
	for range n - 1 {
		if dur >= d.maxEjection/2 {
			return d.maxEjection
		}
		dur *= 2
	}
	return dur
}

// endpoint returns key's state, adding it if it is new.
func (d *OutlierDetector[K]) endpoint(key K) *endpoint {
	d.mu.RLock()
	ep := d.keys[key]
	d.mu.RUnlock()
	if ep != nil {
		return ep
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if ep = d.keys[key]; ep == nil {
		ep = &endpoint{}
		if d.rate > 0 {
			ep.window = newWindow(d.interval)
		}
		d.keys[key] = ep
	}
	return ep
}

// reset clears the counts of a key that was just ejected or returned.
// ep.mu must be held.
func (ep *endpoint) reset() {
	ep.streak = 0
	if ep.window != nil {
		ep.window.reset()
	}
}

func (d *OutlierDetector[K]) now() int64 { return int64(time.Since(d.start)) }
