package resil

import (
	"context"
	"errors"
	"math"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// fakeCPU is a CPU source whose usage the test sets. Each read adds one
// second of available CPU time, of which usage was busy; with gc false,
// reads report no change, as between garbage collections.
type fakeCPU struct {
	mu          sync.Mutex
	usage       float64
	busy, total float64
	frozen      bool
}

func (c *fakeCPU) set(usage float64, frozen bool) {
	c.mu.Lock()
	c.usage, c.frozen = usage, frozen
	c.mu.Unlock()
}

func (c *fakeCPU) read() (busy, total float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.frozen {
		c.busy += c.usage
		c.total++
	}
	return c.busy, c.total
}

func mustShedder(t *testing.T, cfg ShedderConfig, cpu *fakeCPU) *Shedder {
	t.Helper()
	s, err := newShedder(cfg, cpu.read)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

// tick advances the fake clock by n sampling intervals and lets the sampler
// run.
func tick(n int, interval time.Duration) {
	time.Sleep(time.Duration(n) * interval)
	synctest.Wait()
}

func TestShedderRejectsAboveThreshold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cpu := &fakeCPU{usage: 0.5}
		s := mustShedder(t, ShedderConfig{Threshold: 0.8, Decay: 0.5}, cpu)
		if !s.Allow() || s.Usage() != 0 {
			t.Fatalf("new shedder: Allow = %t, Usage = %v", s.Allow(), s.Usage())
		}
		const interval = 250 * time.Millisecond
		tick(1, interval)
		if got := s.Usage(); got != 0.25 {
			t.Fatalf("Usage after one sample = %v, want 0.25", got)
		}
		cpu.set(1, false)
		tick(2, interval) // 0.625, then 0.8125
		if s.Allow() {
			t.Fatalf("Allow at usage %v = true, want false above 0.8", s.Usage())
		}
		err := s.Do(t.Context(), func(context.Context) error { t.Error("op ran"); return nil })
		if !errors.Is(err, ErrOverloaded) || !errors.Is(err, ErrRejected) {
			t.Fatalf("Do = %v, want ErrOverloaded", err)
		}
		// Between garbage collections the totals do not move, and the
		// average stays where it is.
		cpu.set(0, true)
		tick(10, interval)
		if s.Allow() || s.Usage() != 0.8125 {
			t.Fatalf("after reads with no change: Allow = %t, Usage = %v", s.Allow(), s.Usage())
		}
		cpu.set(0, false)
		tick(1, interval)
		if !s.Allow() {
			t.Fatalf("Allow at usage %v = false", s.Usage())
		}
		v, err := s.Get(t.Context(), func(context.Context) (int, error) { return 7, nil })
		if v != 7 || err != nil {
			t.Fatalf("Get = %d, %v", v, err)
		}
	})
}

func TestShedderClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cpu := &fakeCPU{usage: 1}
		s := mustShedder(t, ShedderConfig{Decay: 0.1}, cpu)
		tick(4, 250*time.Millisecond)
		if s.Allow() {
			t.Fatal("Allow at full usage = true")
		}
		s.Close()
		s.Close()
		if err := s.Do(t.Context(), succeed); err != nil {
			t.Fatalf("Do after Close = %v, want every call allowed", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.Do(ctx, func(context.Context) error { t.Error("op ran"); return nil }); err != context.Canceled {
			t.Fatalf("Do with ended ctx = %v", err)
		}
	})
}

func TestShedderReadsRuntimeMetrics(t *testing.T) {
	s, err := NewShedder(ShedderConfig{Interval: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	read := newCPUReader()
	for deadline := time.Now().Add(20 * time.Millisecond); time.Now().Before(deadline); {
		runtime.GC() // burn CPU; runtime/metrics also moves when a collection ends
	}
	busy, total := read()
	if !(total > 0) || !(busy > 0) {
		t.Fatalf("CPU reader = %v busy of %v, want both positive after busy work", busy, total)
	}
	for range 5 {
		runtime.GC()
		time.Sleep(2 * time.Millisecond)
	}
	if u := s.Usage(); u < 0 || u > 1 {
		t.Fatalf("Usage = %v, want a share in [0, 1]", u)
	}
}

func TestShedderConfigValidation(t *testing.T) {
	for _, cfg := range []ShedderConfig{
		{Threshold: -0.1},
		{Threshold: 1.1},
		{Threshold: math.NaN()},
		{Interval: -1},
		{Decay: 1},
		{Decay: -0.5},
	} {
		if _, err := NewShedder(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid shedder config: ") {
			t.Errorf("NewShedder(%+v) = %v", cfg, err)
		}
	}
}

func BenchmarkShedderAllow(b *testing.B) {
	s, err := NewShedder(ShedderConfig{})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s.Allow()
		}
	})
}
