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

// ShedderConfig configures a [Shedder]. The zero value is valid: the
// shedder rejects work while the process uses more than 90% of its CPU,
// sampled every 250ms.
type ShedderConfig struct {
	// Threshold is the CPU usage, as a share of the CPU time available to
	// the process, above which work is rejected. The time available is the
	// wall time times GOMAXPROCS or, on Linux, the cgroup CPU limit if that
	// is lower, as for a container limited to a fraction of a CPU, where Go
	// sets GOMAXPROCS to at least 2. It must be in (0, 1]. Zero means 0.9.
	Threshold float64

	// Interval is how often CPU usage is sampled. Zero means 250ms.
	Interval time.Duration

	// Decay is the weight of the previous average against each new sample,
	// in [0, 1): higher values smooth out brief spikes but react more
	// slowly. Zero means 0.95, which at the default Interval averages over
	// about five seconds.
	Decay float64
}

// Validate reports invalid settings without creating a Shedder. A zero
// ShedderConfig is valid. NewShedder checks the same.
func (cfg ShedderConfig) Validate() error {
	var errs []error
	if !(cfg.Threshold >= 0 && cfg.Threshold <= 1) {
		errs = append(errs, fmt.Errorf("threshold must be in (0, 1], got %v", cfg.Threshold))
	}
	if cfg.Interval < 0 {
		errs = append(errs, fmt.Errorf("interval must not be negative, got %s", cfg.Interval))
	}
	if !(cfg.Decay >= 0 && cfg.Decay < 1) {
		errs = append(errs, fmt.Errorf("decay must be in [0, 1), got %v", cfg.Decay))
	}
	if len(errs) > 0 {
		return fmt.Errorf("resil: invalid shedder config: %w", errors.Join(errs...))
	}
	return nil
}

// Shedder rejects work while the process is short of CPU, so that a server
// under more load than it can handle answers some requests quickly with
// [ErrOverloaded] instead of answering all of them slowly. Put it at the
// front of a server, before any work is done for a request.
//
// A background goroutine samples the process's CPU usage, from getrusage on
// Unix systems and from [runtime/metrics] elsewhere, and keeps an
// exponentially weighted moving average;
// [Shedder.Allow] only reads the result. Close stops the goroutine.
//
// A Shedder is safe for concurrent use. Create one per process with
// [NewShedder] and share it.
type Shedder struct {
	threshold float64
	decay     float64
	usage     atomic.Uint64 // float64 bits of the average
	shedding  atomic.Bool
	done      chan struct{}
	stopped   chan struct{}
	closeOnce sync.Once
}

// NewShedder returns a Shedder and starts its sampling goroutine, or returns
// an error if cfg is invalid. Call [Shedder.Close] when it is no longer
// needed.
func NewShedder(cfg ShedderConfig) (*Shedder, error) {
	return newShedder(cfg, newCPUReader())
}

// newShedder is NewShedder with the CPU source, which returns cumulative
// busy and total CPU seconds, as a parameter for tests.
func newShedder(cfg ShedderConfig, read func() (busy, total float64)) (*Shedder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s := &Shedder{
		threshold: cmp.Or(cfg.Threshold, 0.9),
		decay:     cmp.Or(cfg.Decay, 0.95),
		done:      make(chan struct{}),
		stopped:   make(chan struct{}),
	}
	go s.run(cmp.Or(cfg.Interval, 250*time.Millisecond), read)
	return s, nil
}

// Allow reports whether the process has CPU to spare for more work: false
// while average CPU usage is above Threshold. It reads one atomic value.
func (s *Shedder) Allow() bool { return !s.shedding.Load() }

// Usage returns the average CPU usage, as a share in [0, 1] of the CPU time
// available to the process. It is zero until the first sample.
func (s *Shedder) Usage() float64 { return math.Float64frombits(s.usage.Load()) }

// Do runs op if [Shedder.Allow] reports true and returns its error
// unchanged. It returns [ErrOverloaded] without calling op while the process
// is overloaded, or the cause of ctx without calling op if ctx has ended.
func (s *Shedder) Do(ctx context.Context, op func(context.Context) error) error {
	_, err := s.Get(ctx, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Shedder.Do] for operations that return a value.
func (s *Shedder) Get[T any](ctx context.Context, op func(context.Context) (T, error)) (T, error) {
	if ctx.Err() != nil {
		var zero T
		return zero, context.Cause(ctx)
	}
	if !s.Allow() {
		var zero T
		return zero, ErrOverloaded
	}
	return op(ctx)
}

// Close stops sampling and waits for the sampling goroutine to return. From
// then on the Shedder allows every call. Close may be called more than once.
func (s *Shedder) Close() {
	s.closeOnce.Do(func() { close(s.done) })
	<-s.stopped
	s.shedding.Store(false)
}

func (s *Shedder) run(interval time.Duration, read func() (busy, total float64)) {
	defer close(s.stopped)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	lastBusy, lastTotal := read()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
		busy, total := read()
		// A source with coarse updates, such as runtime/metrics, which
		// moves only when a garbage collection ends, may have nothing new.
		if total <= lastTotal {
			continue
		}
		s.observe(max(0, min(1, (busy-lastBusy)/(total-lastTotal))))
		lastBusy, lastTotal = busy, total
	}
}

// observe adds a usage sample to the average. Only the sampling goroutine
// calls it.
func (s *Shedder) observe(sample float64) {
	usage := s.Usage()*s.decay + sample*(1-s.decay)
	s.usage.Store(math.Float64bits(usage))
	s.shedding.Store(usage > s.threshold)
}
