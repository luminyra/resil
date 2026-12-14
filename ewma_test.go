package resil

import (
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustEWMA(t testing.TB, cfg PeakEWMAConfig) *PeakEWMA {
	t.Helper()
	e, err := NewPeakEWMA(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func near(got, want time.Duration) bool {
	return math.Abs(float64(got-want)) <= 1e-6*float64(want)+1
}

func TestPeakEWMA(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := mustEWMA(t, PeakEWMAConfig{Decay: 10 * time.Second})
		if v := e.Value(); v != 0 {
			t.Fatalf("Value before any observation = %s, want 0", v)
		}
		e.Observe(100 * time.Millisecond)
		if v := e.Value(); v != 100*time.Millisecond {
			t.Fatalf("Value = %s, want the first latency", v)
		}
		e.Observe(300 * time.Millisecond) // a peak replaces the average at once
		if v := e.Value(); v != 300*time.Millisecond {
			t.Fatalf("Value after a peak = %s, want 300ms", v)
		}
		time.Sleep(10 * time.Second)
		peak := float64(300 * time.Millisecond)
		decayed := time.Duration(peak / math.E)
		if v := e.Value(); !near(v, decayed) {
			t.Fatalf("Value after one decay time = %s, want %s", v, decayed)
		}
		// A lower latency is weighted by the time since the last update.
		e.Observe(30 * time.Millisecond)
		low := float64(30 * time.Millisecond)
		want := time.Duration(peak/math.E + low*(1-1/math.E))
		if v := e.Value(); !near(v, want) {
			t.Fatalf("Value = %s, want %s", v, want)
		}
		// Observations with no time between them do not move the average.
		e.Observe(time.Millisecond)
		if v := e.Value(); !near(v, want) {
			t.Fatalf("Value = %s, want %s unchanged", v, want)
		}
		e.Observe(-time.Second)
		time.Sleep(time.Hour)
		if v := e.Value(); v != 0 {
			t.Fatalf("Value after an hour = %s, want it decayed to zero", v)
		}
	})
}

func TestPeakEWMAInitial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := mustEWMA(t, PeakEWMAConfig{Initial: 50 * time.Millisecond})
		if v := e.Value(); v != 50*time.Millisecond {
			t.Fatalf("Value = %s, want Initial", v)
		}
		time.Sleep(DefaultEWMADecay)
		e.Observe(50 * time.Millisecond)
		if v := e.Value(); !near(v, 50*time.Millisecond) {
			t.Fatalf("Value = %s, want 50ms", v)
		}
	})
}

func TestPeakEWMAConcurrent(t *testing.T) {
	e := mustEWMA(t, PeakEWMAConfig{})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 1000 {
				e.Observe(time.Duration(i+1) * time.Millisecond)
				e.Value()
			}
		})
	}
	wg.Wait()
	if v := e.Value(); v <= 0 || v > 8*time.Millisecond {
		t.Fatalf("Value = %s, want within the observed latencies", v)
	}
}

func TestPeakEWMAConfigValidation(t *testing.T) {
	for _, cfg := range []PeakEWMAConfig{{Decay: -1}, {Initial: -1}} {
		if _, err := NewPeakEWMA(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid peak EWMA config: ") {
			t.Errorf("NewPeakEWMA(%+v) = %v", cfg, err)
		}
	}
}

func BenchmarkPeakEWMA(b *testing.B) {
	e := mustEWMA(b, PeakEWMAConfig{})
	b.Run("observe", func(b *testing.B) {
		for b.Loop() {
			e.Observe(time.Millisecond)
		}
	})
	b.Run("value", func(b *testing.B) {
		for b.Loop() {
			e.Value()
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				e.Observe(time.Millisecond)
			}
		})
	})
}
