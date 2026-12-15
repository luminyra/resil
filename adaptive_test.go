package resil

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func mustAdaptive(t testing.TB, cfg AdaptiveLimiterConfig) *AdaptiveLimiter {
	t.Helper()
	l, err := NewAdaptiveLimiter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// load runs rounds of calls that take latency each, with as many calls in
// flight as the limit allows, for d.
func load(l *AdaptiveLimiter, d, latency time.Duration) {
	end := time.Now().Add(d)
	permits := make([]Permit, 0, l.Limit())
	for time.Now().Before(end) {
		permits = permits[:0]
		for {
			p, ok := l.Acquire()
			if !ok {
				break
			}
			permits = append(permits, p)
		}
		time.Sleep(latency)
		for _, p := range permits {
			p.Done()
		}
	}
}

func TestAdaptiveLimiterRejectsAtLimit(t *testing.T) {
	l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 2})
	a, ok1 := l.Acquire()
	b, ok2 := l.Acquire()
	if !ok1 || !ok2 || l.Inflight() != 2 {
		t.Fatalf("Acquire = %t, %t with %d in flight, want two slots", ok1, ok2, l.Inflight())
	}
	if p, ok := l.Acquire(); ok || p != (Permit{}) {
		t.Fatal("Acquire beyond the limit succeeded")
	}
	err := l.Do(t.Context(), func(context.Context) error { t.Error("op ran"); return nil })
	if !errors.Is(err, ErrOverloaded) || !errors.Is(err, ErrRejected) || err.Error() != "resil: overloaded" {
		t.Fatalf("Do at the limit = %v, want ErrOverloaded", err)
	}
	a.Ignore()
	b.Done()
	if l.Inflight() != 0 {
		t.Fatalf("Inflight = %d after releasing both", l.Inflight())
	}
	// The zero Permit, from a failed Acquire, ignores both.
	Permit{}.Done()
	Permit{}.Ignore()
}

func TestAdaptiveLimiterGrowsWhileLatencyIsSteady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 20, Window: 100 * time.Millisecond})
		load(l, 2*time.Second, 10*time.Millisecond)
		if l.Limit() <= 20 {
			t.Fatalf("limit = %d after steady latency, want above 20", l.Limit())
		}
	})
}

func TestAdaptiveLimiterShrinksWhenLatencyRises(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 50, MinLimit: 10, Window: 100 * time.Millisecond})
		load(l, 2*time.Second, 10*time.Millisecond)
		before := l.Limit()
		load(l, 3*time.Second, 80*time.Millisecond)
		if after := l.Limit(); after >= before/2 || after < 10 {
			t.Fatalf("limit = %d after latency rose eightfold, want below half of %d and at least MinLimit", after, before)
		}
	})
}

func TestAdaptiveLimiterRecoversAfterOverload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{Window: 100 * time.Millisecond})
		load(l, time.Second, 10*time.Millisecond)
		load(l, 30*time.Second, 100*time.Millisecond) // the long-term average catches up
		low := l.Limit()
		load(l, 5*time.Second, 10*time.Millisecond)
		if l.Limit() <= low {
			t.Fatalf("limit = %d after latency returned to normal, want above %d", l.Limit(), low)
		}
	})
}

func TestAdaptiveLimiterKeepsUntestedLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 40, Window: 100 * time.Millisecond})
		for range 100 { // one call at a time: far below half the limit
			p, _ := l.Acquire()
			time.Sleep(10 * time.Millisecond)
			p.Done()
		}
		if l.Limit() != 40 {
			t.Fatalf("limit = %d, want 40: the limit was never approached", l.Limit())
		}
	})
}

func TestAdaptiveLimiterWindowNeedsSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 1, Window: 100 * time.Millisecond})
		for range adaptiveMinSamples - 1 {
			p, _ := l.Acquire()
			time.Sleep(time.Second)
			p.Done()
		}
		if l.estimate != 1 {
			t.Fatalf("estimate = %v, want no update before %d samples", l.estimate, adaptiveMinSamples)
		}
		p, _ := l.Acquire()
		time.Sleep(time.Second)
		p.Done()
		if l.estimate != 1.8 { // 1 × 0.8 + (1 + 4) × 0.2
			t.Fatalf("estimate = %v after enough samples, want 1.8", l.estimate)
		}
	})
}

func TestAdaptiveLimiterGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustAdaptive(t, AdaptiveLimiterConfig{InitialLimit: 1})
		v, err := l.Get(t.Context(), func(context.Context) (int, error) { return 7, nil })
		if v != 7 || err != nil {
			t.Fatalf("Get = %d, %v", v, err)
		}
		if err := l.Do(t.Context(), fail); err != errBoom {
			t.Fatalf("Do = %v, want op's error", err)
		}
		if err := l.Do(t.Context(), func(context.Context) error { return ErrOpen }); err != ErrOpen {
			t.Fatalf("Do = %v", err)
		}
		if got := l.samples.Load(); got != 2 {
			t.Fatalf("samples = %d, want 2: the rejection is not recorded", got)
		}
		ctx, cancel := context.WithCancel(t.Context())
		l.Do(ctx, func(context.Context) error { cancel(); return ctx.Err() })
		if got := l.samples.Load(); got != 2 {
			t.Fatalf("samples = %d, want 2: the cancelled call is not recorded", got)
		}
		if err := l.Do(ctx, func(context.Context) error { t.Error("op ran"); return nil }); err != context.Canceled {
			t.Fatalf("Do with ended ctx = %v", err)
		}
		func() {
			defer func() { recover() }()
			l.Do(t.Context(), func(context.Context) error { panic("boom") })
		}()
		if l.Inflight() != 0 || l.samples.Load() != 2 {
			t.Fatalf("after a panic: %d in flight, %d samples", l.Inflight(), l.samples.Load())
		}
	})
}

func TestAdaptiveLimiterConfigValidation(t *testing.T) {
	for _, cfg := range []AdaptiveLimiterConfig{
		{InitialLimit: -1},
		{MinLimit: -1},
		{MaxLimit: -1},
		{QueueSize: -1},
		{Window: -1},
		{Tolerance: 0.5},
		{Tolerance: math.Inf(1)},
		{Smoothing: 1.5},
		{Smoothing: math.NaN()},
		{MinLimit: 10, MaxLimit: 5},
		{InitialLimit: 2000},
		{InitialLimit: 5, MinLimit: 10},
	} {
		if _, err := NewAdaptiveLimiter(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid adaptive limiter config: ") {
			t.Errorf("NewAdaptiveLimiter(%+v) = %v", cfg, err)
		}
	}
	for cfg, want := range map[AdaptiveLimiterConfig]int{
		{}:                20,
		{MinLimit: 50}:    50,
		{MaxLimit: 8}:     8,
		{InitialLimit: 3}: 3,
	} {
		if got := mustAdaptive(t, cfg).Limit(); got != want {
			t.Errorf("NewAdaptiveLimiter(%+v).Limit() = %d, want %d", cfg, got, want)
		}
	}
}

func BenchmarkAdaptiveLimiter(b *testing.B) {
	l := mustAdaptive(b, AdaptiveLimiterConfig{InitialLimit: 1000, MaxLimit: 1000})
	b.Run("acquire", func(b *testing.B) {
		for b.Loop() {
			p, _ := l.Acquire()
			p.Done()
		}
	})
	b.Run("do", func(b *testing.B) {
		ctx := b.Context()
		for b.Loop() {
			_ = l.Do(ctx, succeed)
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				p, _ := l.Acquire()
				p.Done()
			}
		})
	})
}

func TestPermitReleasedOnce(t *testing.T) {
	l := mustAdaptive(t, AdaptiveLimiterConfig{})
	for _, ignore := range []bool{false, true} {
		p, _ := l.Acquire()
		copy := p
		if ignore {
			copy.Ignore()
		} else {
			copy.Done()
		}
		p.Done()
		p.Ignore()
		if l.Inflight() != 0 {
			t.Fatal(l.Inflight())
		}
	}
}
