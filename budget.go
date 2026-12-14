package resil

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

// Default values used by [RetryBudgetConfig] for fields left at zero.
const (
	DefaultRetryRatio          = 0.2
	DefaultMinRetriesPerSecond = 10.0
	DefaultBudgetWindow        = 10 * time.Second
)

// NoMinRetries, as RetryBudgetConfig.MinPerSecond, turns off the floor, so
// that retries are limited by Ratio alone.
const NoMinRetries = -1.0

// RetryBudgetConfig configures a [RetryBudget]. The zero value is valid:
// retries may add up to 20% to the requests of the last ten seconds, plus
// ten retries a second however few requests there were.
type RetryBudgetConfig struct {
	// Ratio is how many retries are allowed per request over the last
	// Window: 0.2 lets retries add 20% to the load. It must not be negative.
	// Zero means DefaultRetryRatio.
	Ratio float64

	// MinPerSecond is a floor of retries per second, allowed however few
	// requests there were, so that a service with little traffic can still
	// retry. Zero means DefaultMinRetriesPerSecond; NoMinRetries turns the
	// floor off. It must not be otherwise negative.
	MinPerSecond float64

	// Window is the period over which requests and retries are counted. It
	// is split into ten buckets that expire one at a time. Zero means
	// DefaultBudgetWindow.
	Window time.Duration
}

// Validate reports invalid settings without creating a RetryBudget. A zero
// RetryBudgetConfig is valid. NewRetryBudget checks the same.
func (cfg RetryBudgetConfig) Validate() error {
	var errs []error
	if !(cfg.Ratio >= 0) || math.IsInf(cfg.Ratio, 1) {
		errs = append(errs, fmt.Errorf("ratio must be non-negative and finite, got %v", cfg.Ratio))
	}
	if cfg.MinPerSecond != NoMinRetries && (!(cfg.MinPerSecond >= 0) || math.IsInf(cfg.MinPerSecond, 1)) {
		errs = append(errs, fmt.Errorf("min per second must be non-negative and finite, or NoMinRetries, got %v", cfg.MinPerSecond))
	}
	if cfg.Window != 0 && cfg.Window < bucketCount {
		errs = append(errs, fmt.Errorf("window must be at least %dns, got %s", bucketCount, cfg.Window))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid retry budget config: %w", errors.Join(errs...))
	}
	return nil
}

// RetryBudget caps retries to a share of recent requests, so that retries
// cannot multiply the load on a dependency that is already failing. Without
// a budget, three attempts per call triple the traffic to a dependency that
// fails every call; with the default budget, retries add at most 20%.
//
// Call [RetryBudget.Deposit] once per request and [RetryBudget.Withdraw]
// before each retry, or set it as [Retry.Budget], which does both. A
// RetryBudget is safe for concurrent use and lock-free. Create one with
// [NewRetryBudget] per dependency and share it among every Retry that calls
// that dependency.
type RetryBudget struct {
	ratio   float64
	reserve float64 // MinPerSecond × Window, in retries
	width   int64   // nanoseconds per bucket
	start   time.Time
	buckets [bucketCount]budgetBucket
}

// budgetBucket counts requests and retries over one period of a budget's
// window. epoch is the period's number plus one, so that zero means unused.
type budgetBucket struct {
	epoch       atomic.Int64
	deposits    atomic.Int64
	withdrawals atomic.Int64
}

// NewRetryBudget returns a RetryBudget, or an error if cfg is invalid.
func NewRetryBudget(cfg RetryBudgetConfig) (*RetryBudget, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	window := cmp.Or(cfg.Window, DefaultBudgetWindow)
	perSecond := cmp.Or(cfg.MinPerSecond, DefaultMinRetriesPerSecond)
	if perSecond == NoMinRetries {
		perSecond = 0
	}
	return &RetryBudget{
		ratio:   cmp.Or(cfg.Ratio, DefaultRetryRatio),
		reserve: perSecond * window.Seconds(),
		width:   int64(window / bucketCount),
		start:   time.Now(),
	}, nil
}

// Deposit records a request: a first attempt, not a retry. Each request
// lets Ratio more retries through over the next Window.
func (b *RetryBudget) Deposit() {
	bucket, _ := b.current()
	bucket.deposits.Add(1)
}

// Withdraw records a retry and reports true if the budget allows it, or
// reports false, recording nothing, if retries over the last Window have
// reached Ratio × requests plus the MinPerSecond floor. A caller that gets
// false should give up and return the last error.
//
// Under concurrent use the check and the record are not one step, so a
// burst of simultaneous withdrawals may exceed the budget by a few retries.
func (b *RetryBudget) Withdraw() bool {
	bucket, epoch := b.current()
	var deposits, withdrawals int64
	for i := range b.buckets {
		bk := &b.buckets[i]
		if bk.epoch.Load() > epoch-bucketCount {
			deposits += bk.deposits.Load()
			withdrawals += bk.withdrawals.Load()
		}
	}
	if float64(withdrawals+1) > b.ratio*float64(deposits)+b.reserve {
		return false
	}
	bucket.withdrawals.Add(1)
	return true
}

// current returns the bucket for the present period, clearing it if it last
// held an older period, and the period's epoch.
//
// Clearing is a compare-and-swap of the epoch followed by stores of the
// counts, so a count added by another goroutine between the two may be lost.
// That happens only at a bucket boundary and only under contention, and
// costs the budget at most a few counts.
func (b *RetryBudget) current() (*budgetBucket, int64) {
	epoch := int64(time.Since(b.start))/b.width + 1
	bucket := &b.buckets[epoch%bucketCount]
	if old := bucket.epoch.Load(); old < epoch && bucket.epoch.CompareAndSwap(old, epoch) {
		bucket.deposits.Store(0)
		bucket.withdrawals.Store(0)
	}
	return bucket, epoch
}
