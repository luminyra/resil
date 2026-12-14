package resil

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"
)

// DefaultEWMADecay is the decay time used by [PeakEWMAConfig] when Decay is
// left at zero, as in Finagle and Linkerd.
const DefaultEWMADecay = 10 * time.Second

// PeakEWMAConfig configures a [PeakEWMA]. The zero value is valid.
type PeakEWMAConfig struct {
	// Decay is the time constant of the average: an observation's weight
	// falls to 1/e after Decay. Zero means DefaultEWMADecay.
	Decay time.Duration

	// Initial is the value before the first observation. Zero, the default,
	// makes a new endpoint look fast, so that a balancer tries it soon.
	Initial time.Duration
}

// Validate reports invalid settings without creating a PeakEWMA. NewPeakEWMA
// checks the same.
func (cfg PeakEWMAConfig) Validate() error {
	var errs []error
	if cfg.Decay < 0 {
		errs = append(errs, fmt.Errorf("decay must not be negative, got %s", cfg.Decay))
	}
	if cfg.Initial < 0 {
		errs = append(errs, fmt.Errorf("initial must not be negative, got %s", cfg.Initial))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid peak EWMA config: %w", errors.Join(errs...))
	}
	return nil
}

// PeakEWMA tracks an endpoint's latency for a load balancer, as the peak
// exponentially weighted moving average of Finagle and Linkerd: a latency
// above the average replaces it at once, while lower latencies pull it down
// gradually, weighted by the time since the last observation. The average
// also decays toward zero while nothing is observed, so an endpoint that was
// slow and has since been avoided gets tried again.
//
// A balancer that picks the better of two random endpoints (power of two
// choices) compares Value × (calls in flight + 1) for each, so that an
// endpoint is avoided both when it is slow and when it is busy.
//
// A PeakEWMA is lock-free and safe for concurrent use. Create one per
// endpoint with [NewPeakEWMA].
type PeakEWMA struct {
	tau   float64 // decay time, in nanoseconds
	start time.Time
	cost  atomic.Uint64 // float64 bits of the average, in nanoseconds
	stamp atomic.Int64  // when cost was last updated, in nanoseconds since start
}

// NewPeakEWMA returns a PeakEWMA, or an error if cfg is invalid.
func NewPeakEWMA(cfg PeakEWMAConfig) (*PeakEWMA, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	e := &PeakEWMA{tau: float64(cmp.Or(cfg.Decay, DefaultEWMADecay)), start: time.Now()}
	e.cost.Store(math.Float64bits(float64(cfg.Initial)))
	return e, nil
}

// Observe records the latency of a call. Negative durations count as zero.
//
// Concurrent observations each decay the average by the time since the
// latest update they saw, so two that race may both decay over the same few
// microseconds; against a decay time of seconds, the difference is lost in
// rounding.
func (e *PeakEWMA) Observe(d time.Duration) {
	now := e.now()
	rtt := float64(max(d, 0))
	for {
		old := e.cost.Load()
		cost := math.Float64frombits(old)
		next := rtt
		if rtt <= cost {
			w := e.weight(now - e.stamp.Load())
			next = cost*w + rtt*(1-w)
		}
		if e.cost.CompareAndSwap(old, math.Float64bits(next)) {
			break
		}
	}
	storeMax(&e.stamp, now)
}

// Value returns the average latency, decayed toward zero by the time since
// the last observation.
func (e *PeakEWMA) Value() time.Duration {
	cost := math.Float64frombits(e.cost.Load())
	if cost == 0 {
		return 0
	}
	return time.Duration(cost * e.weight(e.now()-e.stamp.Load()))
}

// weight returns how much of the average survives elapsed nanoseconds.
func (e *PeakEWMA) weight(elapsed int64) float64 {
	return math.Exp(-float64(max(elapsed, 0)) / e.tau)
}

func (e *PeakEWMA) now() int64 { return int64(time.Since(e.start)) }
