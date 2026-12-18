package resil

import (
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

func TestBackoff(t *testing.T) {
	for _, tt := range []struct {
		name    string
		retry   Retry
		attempt int
		lo, hi  time.Duration
	}{
		{"first", Retry{}, 1, DefaultDelay, DefaultDelay},
		{"negative", Retry{}, math.MinInt, DefaultDelay, DefaultDelay},
		{"second", Retry{}, 2, 2 * DefaultDelay, 2 * DefaultDelay},
		{"cap", Retry{MaxDelay: time.Second}, 20, time.Second, time.Second},
		{"constant", Retry{Delay: time.Second, Multiplier: 1}, 5, time.Second, time.Second},
		{"jitter", Retry{MaxDelay: time.Second, Jitter: 0.25}, 5, 750 * time.Millisecond, time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for range 100 {
				if got := tt.retry.Backoff(tt.attempt); got < tt.lo || got > tt.hi {
					t.Fatalf("Backoff(%d) = %v, want [%v, %v]", tt.attempt, got, tt.lo, tt.hi)
				}
			}
		})
	}
}

func TestRetryWait(t *testing.T) {
	for _, tt := range []struct {
		name    string
		retry   Retry
		attempt int
		cancel  time.Duration // cancel ctx after this; zero: never; negative: before
		want    bool
		elapsed time.Duration
	}{
		{"first", Retry{}, 1, 0, true, DefaultDelay},
		{"third", Retry{Delay: time.Second}, 3, 0, true, 4 * time.Second},
		{"below one", Retry{Delay: time.Second}, 0, 0, true, time.Second},
		{"capped", Retry{Delay: time.Second, MaxDelay: 5 * time.Second}, 10, 0, true, 5 * time.Second},
		{"canceled while waiting", Retry{Delay: time.Second}, 1, time.Second / 2, false, time.Second / 2},
		{"already canceled", Retry{Delay: time.Second}, 1, -1, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				switch {
				case tt.cancel < 0:
					cancel()
				case tt.cancel > 0:
					time.AfterFunc(tt.cancel, cancel)
				}
				start := time.Now()
				if got := tt.retry.Wait(ctx, tt.attempt); got != tt.want {
					t.Errorf("Wait = %v, want %v", got, tt.want)
				}
				if got := time.Since(start); got != tt.elapsed {
					t.Errorf("waited %v, want %v", got, tt.elapsed)
				}
			})
		})
	}
}

func TestSleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		if !Sleep(t.Context(), time.Minute) || time.Since(start) != time.Minute {
			t.Errorf("Sleep(1m) = false or returned after %v", time.Since(start))
		}
		if !Sleep(t.Context(), -time.Second) || time.Since(start) != time.Minute {
			t.Error("Sleep with a negative duration waited or reported failure")
		}
	})
}
