package resil

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"
	"time"
)

var errBoom = errors.New("boom")

// failing returns an operation that fails n times and then returns "ok".
func failing(n int, calls *int) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		*calls++
		if *calls <= n {
			return "", errBoom
		}
		return "ok", nil
	}
}

func TestRetrySucceedsAfterFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		start := time.Now()
		v, err := Retry{}.Get(t.Context(), failing(2, &calls))
		if v != "ok" || err != nil || calls != 3 {
			t.Fatalf("got %q, %v after %d calls", v, err, calls)
		}
		if waited := time.Since(start); waited != 300*time.Millisecond {
			t.Fatalf("waited %s, want 100ms + 200ms", waited)
		}
	})
}

func TestRetryReturnsLastError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		last := errors.New("last")
		err := Retry{Attempts: 4}.Do(t.Context(), func(context.Context) error {
			calls++
			if calls == 4 {
				return last
			}
			return errBoom
		})
		if err != last || calls != 4 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})
}

func TestRetryReturnsLastValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v, err := Retry{Attempts: 2}.Get(t.Context(), func(context.Context) (int, error) {
			return 7, errBoom
		})
		if v != 7 || err != errBoom {
			t.Fatalf("got %d, %v", v, err)
		}
	})
}

func TestRetryWaits(t *testing.T) {
	tests := []struct {
		name  string
		retry Retry
		want  []time.Duration
	}{
		{"defaults", Retry{Attempts: 5}, []time.Duration{100, 200, 400, 800}},
		{"constant", Retry{Attempts: 4, Delay: 50 * time.Millisecond, Multiplier: 1}, []time.Duration{50, 50, 50}},
		{"capped", Retry{Attempts: 5, Delay: 100 * time.Millisecond, Multiplier: 3, MaxDelay: 500 * time.Millisecond}, []time.Duration{100, 300, 500, 500}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var waits []time.Duration
			tt.retry.OnRetry = func(_ int, _ error, wait time.Duration) { waits = append(waits, wait/time.Millisecond) }
			synctest.Test(t, func(t *testing.T) {
				tt.retry.Do(t.Context(), func(context.Context) error { return errBoom })
			})
			if len(waits) != len(tt.want) {
				t.Fatalf("waits = %v, want %v", waits, tt.want)
			}
			for i := range waits {
				if waits[i] != tt.want[i] {
					t.Fatalf("waits = %v, want %v", waits, tt.want)
				}
			}
		})
	}
}

func TestRetryWaitDoesNotOverflow(t *testing.T) {
	r := Retry{Delay: time.Hour, Multiplier: 10, MaxDelay: NoMaxDelay}
	if w := r.wait(100); w != math.MaxInt64 {
		t.Fatalf("wait = %d", w)
	}
	r.MaxDelay = math.MaxInt64 - 1
	if w := r.wait(100); w != r.MaxDelay {
		t.Fatalf("wait = %d, want configured cap %d", w, r.MaxDelay)
	}
}

func TestRetryJitterShortensWait(t *testing.T) {
	r := Retry{Delay: time.Second, Jitter: 0.5}
	for range 1000 {
		if w := r.wait(1); w <= 500*time.Millisecond || w > time.Second {
			t.Fatalf("wait with jitter = %s", w)
		}
	}
}

func TestRetryOnRetryArguments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts []int
		Retry{Attempts: 3, OnRetry: func(attempt int, err error, _ time.Duration) {
			if err != errBoom {
				t.Errorf("err = %v", err)
			}
			attempts = append(attempts, attempt)
		}}.Do(t.Context(), func(context.Context) error { return errBoom })
		if len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
			t.Fatalf("attempts = %v", attempts)
		}
	})
}

func TestRetryStop(t *testing.T) {
	var calls int
	notFound := errors.New("not found")
	err := Retry{Retryable: func(error) bool { return true }}.Do(t.Context(), func(context.Context) error {
		calls++
		return Stop(notFound)
	})
	if calls != 1 || !errors.Is(err, notFound) || err.Error() != "not found" {
		t.Fatalf("got %v after %d calls", err, calls)
	}
	if Stop(nil) != nil {
		t.Fatal("Stop(nil) != nil")
	}
}

func TestRetryStopWrapped(t *testing.T) {
	var calls int
	err := Retry{}.Do(t.Context(), func(context.Context) error {
		calls++
		return errors.Join(errors.New("context"), Stop(errBoom))
	})
	if calls != 1 || !errors.Is(err, errBoom) {
		t.Fatalf("got %v after %d calls", err, calls)
	}
}

func TestIsStop(t *testing.T) {
	for _, tt := range []struct {
		err  error
		want bool
	}{
		{nil, false},
		{errBoom, false},
		{ErrRejected, false},
		{Stop(errBoom), true},
		{fmt.Errorf("order: %w", Stop(errBoom)), true},
		{errors.Join(ErrOpen, Stop(errBoom)), true},
	} {
		if got := IsStop(tt.err); got != tt.want {
			t.Errorf("IsStop(%v) = %t, want %t", tt.err, got, tt.want)
		}
	}
}

func TestRetryDoesNotRetryErrOpen(t *testing.T) {
	var calls int
	err := Retry{}.Do(t.Context(), func(context.Context) error {
		calls++
		return ErrOpen
	})
	if calls != 1 || err != ErrOpen {
		t.Fatalf("got %v after %d calls", err, calls)
	}
}

func TestRetryCustomRetryable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		r := Retry{Attempts: 5, Retryable: func(err error) bool { return err == ErrOpen }}
		r.Do(t.Context(), func(context.Context) error {
			calls++
			if calls < 3 {
				return ErrOpen
			}
			return errBoom
		})
		if calls != 3 {
			t.Fatalf("calls = %d", calls)
		}
	})
}

func TestRetryStopsWhenContextEndsDuringWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		var calls int
		err := Retry{Attempts: 10}.Do(ctx, func(context.Context) error {
			calls++
			return errBoom
		})
		if calls != 2 {
			t.Fatalf("calls = %d", calls)
		}
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errBoom) {
			t.Fatalf("err = %v", err)
		}
		if want := "resil: context deadline exceeded after 2 attempts: boom"; err.Error() != want {
			t.Fatalf("err = %q, want %q", err, want)
		}
	})
}

func TestRetryStopsWhenContextEndsDuringAttempt(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	var calls int
	err := Retry{}.Do(ctx, func(ctx context.Context) error {
		calls++
		cancel()
		return ctx.Err()
	})
	if calls != 1 || err != context.Canceled {
		t.Fatalf("got %v after %d calls", err, calls)
	}
}

func TestRetrySkipsEndedContext(t *testing.T) {
	cause := errors.New("request gone")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	err := Retry{}.Do(ctx, func(context.Context) error {
		t.Error("op ran on an ended context")
		return nil
	})
	if err != cause {
		t.Fatalf("err = %v, want the context's cause", err)
	}
}

func TestRetryInterruptedByCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cause := errors.New("shutting down")
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(50*time.Millisecond, func() { cancel(cause) })
		err := Retry{}.Do(ctx, func(context.Context) error { return errBoom })
		if !errors.Is(err, cause) || !errors.Is(err, context.Canceled) || !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want the cause, context.Canceled and the last failure", err)
		}
		if want := "resil: shutting down after 1 attempts: boom"; err.Error() != want {
			t.Fatalf("err = %q, want %q", err, want)
		}
	})
}

func TestRetryDefaultMaxDelay(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry Retry
		want  time.Duration
	}{
		{"zero", Retry{}, DefaultMaxDelay},
		{"long delay", Retry{Delay: time.Minute}, time.Minute},
		{"explicit", Retry{MaxDelay: time.Second}, time.Second},
		{"no cap", Retry{MaxDelay: NoMaxDelay}, 100 * time.Millisecond << 29},
	} {
		if got := tc.retry.Backoff(30); got != tc.want {
			t.Errorf("%s: Backoff(30) = %s, want %s", tc.name, got, tc.want)
		}
	}
	if got := (Retry{}).Backoff(2); got != 200*time.Millisecond {
		t.Errorf("Backoff(2) = %s, want 200ms below the cap", got)
	}
}

func TestRetryZeroWaitChecksContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if Sleep(ctx, 0) {
		t.Fatal("Sleep(0) with an ended context reported success")
	}
	if !Sleep(t.Context(), 0) {
		t.Fatal("Sleep(0) with a live context reported failure")
	}
}

func TestRetryRetriesTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls int
		v, err := Retry{}.Get(t.Context(), func(ctx context.Context) (string, error) {
			return Timeout(time.Second).Get(ctx, func(ctx context.Context) (string, error) {
				calls++
				if calls == 1 {
					<-ctx.Done() // the first attempt hangs
					return "", ctx.Err()
				}
				return "ok", nil
			})
		})
		if v != "ok" || err != nil || calls != 2 {
			t.Fatalf("got %q, %v after %d calls", v, err, calls)
		}
	})
}

func TestRetryValidation(t *testing.T) {
	tests := []Retry{
		{Attempts: -1},
		{Delay: -1},
		{MaxDelay: -1},
		{Multiplier: 0.5},
		{Multiplier: math.NaN()},
		{Jitter: -0.1},
		{Jitter: 1.1},
		{Jitter: math.NaN()},
	}
	for _, r := range tests {
		called := false
		err := r.Do(t.Context(), func(context.Context) error { called = true; return nil })
		if err == nil || called {
			t.Errorf("%+v: err = %v, called = %v", r, err, called)
		}
	}
	valid := Retry{Attempts: 1, Multiplier: 1, Jitter: 1}
	if err := valid.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("valid retry: %v", err)
	}
}

func BenchmarkRetryFirstAttemptSucceeds(b *testing.B) {
	ctx := b.Context()
	op := func(context.Context) (int, error) { return 1, nil }
	r := Retry{Attempts: 5}
	for b.Loop() {
		r.Get(ctx, op)
	}
}

func TestRetryValidate(t *testing.T) {
	if err := (Retry{}).Validate(); err != nil {
		t.Fatal(err)
	}
	retry := Retry{Attempts: -1, Multiplier: 0.5}
	want := retry.Validate()
	if want == nil {
		t.Fatal("invalid settings accepted")
	}
	err := retry.Do(t.Context(), func(context.Context) error {
		t.Fatal("invalid retry ran an operation")
		return nil
	})
	if err == nil || err.Error() != want.Error() {
		t.Fatalf("Do error = %v, want %v", err, want)
	}
}

func TestRetryWaitFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errHint := errors.New("rate limited")
		errNeg := errors.New("past date")
		var waits []time.Duration
		calls := 0
		r := Retry{
			Attempts:   4,
			Delay:      100 * time.Millisecond,
			Multiplier: 2,
			WaitFor: func(attempt int, err error) (time.Duration, bool) {
				switch {
				case errors.Is(err, errHint):
					return 3 * time.Second, true
				case errors.Is(err, errNeg):
					return -5 * time.Second, true
				default:
					return 0, false
				}
			},
			OnRetry: func(_ int, _ error, wait time.Duration) {
				waits = append(waits, wait)
			},
		}
		start := time.Now()
		err := r.Do(t.Context(), func(context.Context) error {
			calls++
			switch calls {
			case 1:
				return errHint // WaitFor -> 3s
			case 2:
				return errBoom // fallback -> Backoff(2) = 200ms
			case 3:
				return errNeg // WaitFor(-5s) clamped -> 0
			default:
				return nil
			}
		})
		if err != nil || calls != 4 {
			t.Fatalf("err = %v, calls = %d", err, calls)
		}
		want := []time.Duration{3 * time.Second, 200 * time.Millisecond, 0}
		if len(waits) != len(want) {
			t.Fatalf("waits = %v, want %v", waits, want)
		}
		for i := range want {
			if waits[i] != want[i] {
				t.Fatalf("waits[%d] = %s, want %s", i, waits[i], want[i])
			}
		}
		if elapsed := time.Since(start); elapsed != 3200*time.Millisecond {
			t.Fatalf("elapsed = %s, want 3.2s", elapsed)
		}
	})
}
