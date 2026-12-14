package resil

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustOutlier[K comparable](t testing.TB, cfg OutlierConfig[K]) *OutlierDetector[K] {
	t.Helper()
	d, err := NewOutlierDetector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func failN[K comparable](d *OutlierDetector[K], key K, n int) {
	for range n {
		d.Failure(key)
	}
}

func TestOutlierEjectsAfterConsecutiveFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var ejections []time.Duration
		d := mustOutlier(t, OutlierConfig[string]{
			OnEject: func(key string, dur time.Duration) {
				if key != "10.0.0.1:443" {
					t.Errorf("ejected %q", key)
				}
				ejections = append(ejections, dur)
			},
		})
		const host = "10.0.0.1:443"
		failN(d, host, 4)
		d.Success(host) // resets the streak
		failN(d, host, 4)
		if d.Ejected(host) {
			t.Fatal("ejected after 4 failures in a row")
		}
		d.Failure(host)
		if !d.Ejected(host) || len(ejections) != 1 || ejections[0] != DefaultBaseEjection {
			t.Fatalf("after 5 failures: Ejected = %t, ejections %v; want one of %s", d.Ejected(host), ejections, DefaultBaseEjection)
		}
		// Calls that were in flight when the key was ejected are ignored.
		failN(d, host, 10)
		if len(ejections) != 1 {
			t.Fatalf("ejections = %v, want failures while ejected ignored", ejections)
		}
		time.Sleep(DefaultBaseEjection - time.Nanosecond)
		if !d.Ejected(host) {
			t.Fatal("returned before its ejection time")
		}
		time.Sleep(time.Nanosecond)
		if d.Ejected(host) {
			t.Fatal("still ejected after its ejection time")
		}
		// The streak starts over on return; a second ejection lasts twice
		// as long.
		failN(d, host, 4)
		if d.Ejected(host) {
			t.Fatal("ejected by failures from before the ejection")
		}
		d.Failure(host)
		if len(ejections) != 2 || ejections[1] != 2*DefaultBaseEjection {
			t.Fatalf("ejections = %v, want the second to double", ejections)
		}
		if d.Ejected("unknown") {
			t.Fatal("an unknown key is ejected")
		}
	})
}

func TestOutlierBackoffCapsAndHeals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var last time.Duration
		d := mustOutlier(t, OutlierConfig[int]{
			ConsecutiveFailures: 1,
			Interval:            time.Minute,
			BaseEjection:        10 * time.Second,
			MaxEjection:         35 * time.Second,
			OnEject:             func(_ int, dur time.Duration) { last = dur },
		})
		for _, want := range []time.Duration{10 * time.Second, 20 * time.Second, 35 * time.Second, 35 * time.Second} {
			d.Failure(1)
			if last != want {
				t.Fatalf("ejection = %s, want %s", last, want)
			}
			time.Sleep(last)
		}
		// Two intervals of health take two doublings back off: four
		// ejections so far, so the next is the third step.
		d.Success(1)
		time.Sleep(2 * time.Minute)
		d.Failure(1)
		if last != 35*time.Second {
			t.Fatalf("ejection after healing two steps = %s, want 35s (third step)", last)
		}
		time.Sleep(last)
		d.Success(1)
		time.Sleep(time.Hour)
		d.Failure(1)
		if last != 10*time.Second {
			t.Fatalf("ejection after an hour of health = %s, want BaseEjection", last)
		}
	})
}

func TestOutlierMaxEjectedFraction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := mustOutlier(t, OutlierConfig[string]{ConsecutiveFailures: 1, MaxEjectedFraction: 0.2})
		for i := range 10 {
			d.Add(fmt.Sprint("host-", i))
		}
		d.Add("host-0") // adding twice is harmless
		if d.Len() != 10 {
			t.Fatalf("Len = %d", d.Len())
		}
		for i := range 10 {
			d.Failure(fmt.Sprint("host-", i))
		}
		ejected := 0
		for i := range 10 {
			if d.Ejected(fmt.Sprint("host-", i)) {
				ejected++
			}
		}
		if ejected != 2 {
			t.Fatalf("%d of 10 ejected, want 2 at 20%%", ejected)
		}
		// host-9 failed while the cap was reached; it is ejected on its
		// next failure once room frees up.
		time.Sleep(DefaultBaseEjection)
		d.Failure("host-9")
		if !d.Ejected("host-9") {
			t.Fatal("host-9 not ejected once the others returned")
		}
		d.Remove("host-9")
		if d.Ejected("host-9") || d.Len() != 9 {
			t.Fatal("a removed key is still tracked")
		}
	})
}

func TestOutlierSingleKeyCanBeEjected(t *testing.T) {
	d := mustOutlier(t, OutlierConfig[string]{ConsecutiveFailures: 1})
	d.Failure("only")
	if !d.Ejected("only") {
		t.Fatal("the first ejection must be allowed, as in Envoy")
	}
}

func TestOutlierFailureRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := mustOutlier(t, OutlierConfig[string]{FailureRate: 0.5, MinRequests: 4, Interval: 10 * time.Second, MaxEjectedFraction: 1})
		d.Failure("a")
		d.Failure("a")
		d.Success("a")
		if d.Ejected("a") {
			t.Fatal("ejected below MinRequests")
		}
		failN(d, "b", 10) // consecutive failures are off when only FailureRate is set
		if !d.Ejected("b") {
			t.Fatal("b not ejected at 100% failures")
		}
		time.Sleep(10 * time.Second) // a's calls expire
		d.Success("a")
		d.Success("a")
		d.Success("a")
		d.Failure("a")
		if d.Ejected("a") {
			t.Fatal("ejected at 25%")
		}
		d.Failure("a")
		d.Failure("a")
		if !d.Ejected("a") {
			t.Fatal("not ejected at 50%")
		}
	})
}

func TestOutlierConcurrent(t *testing.T) {
	d := mustOutlier(t, OutlierConfig[int]{ConsecutiveFailures: 3, FailureRate: 0.9, MaxEjectedFraction: 1})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 1000 {
				key := (g + i) % 16
				if i%2 == 0 {
					d.Failure(key)
				} else {
					d.Success(key)
				}
				d.Ejected(key)
			}
		})
	}
	wg.Wait()
}

func TestOutlierConfigValidation(t *testing.T) {
	for _, cfg := range []OutlierConfig[string]{
		{ConsecutiveFailures: -1},
		{FailureRate: 1.5},
		{FailureRate: math.NaN()},
		{MinRequests: 5},
		{FailureRate: 0.5, MinRequests: -1},
		{Interval: 5},
		{BaseEjection: -1},
		{MaxEjection: -1},
		{MaxEjectedFraction: 1.5},
	} {
		if _, err := NewOutlierDetector(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid outlier config: ") {
			t.Errorf("NewOutlierDetector(%+v) = %v", cfg, err)
		}
	}
	d := mustOutlier(t, OutlierConfig[string]{BaseEjection: time.Hour})
	if d.maxEjection != time.Hour {
		t.Fatalf("max ejection = %s, want BaseEjection when it exceeds the default", d.maxEjection)
	}
}

func BenchmarkOutlierDetector(b *testing.B) {
	d := mustOutlier(b, OutlierConfig[string]{})
	keys := make([]string, 64)
	for i := range keys {
		keys[i] = fmt.Sprint("10.0.0.", i, ":443")
		d.Add(keys[i])
	}
	b.Run("ejected", func(b *testing.B) {
		i := 0
		for b.Loop() {
			d.Ejected(keys[i%len(keys)])
			i++
		}
	})
	b.Run("success", func(b *testing.B) {
		i := 0
		for b.Loop() {
			d.Success(keys[i%len(keys)])
			i++
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				d.Ejected(keys[i%len(keys)])
				d.Success(keys[i%len(keys)])
				i++
			}
		})
	})
}
