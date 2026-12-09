package resil

import (
	"math"
	"testing"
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
