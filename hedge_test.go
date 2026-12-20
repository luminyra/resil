package resil

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/conc"
)

// replica answers after the latency of the attempt with the given number,
// starting at 1, or when its context ends.
func replica(latencies ...time.Duration) (op func(context.Context) (int, error), calls *atomic.Int32, canceled *atomic.Int32) {
	calls, canceled = new(atomic.Int32), new(atomic.Int32)
	op = func(ctx context.Context) (int, error) {
		n := int(calls.Add(1))
		select {
		case <-time.After(latencies[n-1]):
			return n, nil
		case <-ctx.Done():
			canceled.Add(1)
			return 0, ctx.Err()
		}
	}
	return op, calls, canceled
}

func TestHedgeFastCallNeedsNoBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		op, calls, _ := replica(50 * time.Millisecond)
		v, err := Hedge{Delay: 100 * time.Millisecond}.Get(t.Context(), op)
		if v != 1 || err != nil || calls.Load() != 1 {
			t.Fatalf("Get = %d, %v after %d calls; want 1, nil after 1", v, err, calls.Load())
		}
	})
}

func TestHedgeBackupWins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		op, calls, canceled := replica(time.Second, 50*time.Millisecond)
		start := time.Now()
		v, err := Hedge{Delay: 100 * time.Millisecond}.Get(t.Context(), op)
		if v != 2 || err != nil {
			t.Fatalf("Get = %d, %v; want the backup's 2", v, err)
		}
		if d := time.Since(start); d != 150*time.Millisecond {
			t.Fatalf("returned after %s, want 150ms", d)
		}
		if calls.Load() != 2 || canceled.Load() != 1 {
			t.Fatalf("calls %d, canceled %d; want 2, 1 (the slow call has returned)", calls.Load(), canceled.Load())
		}
	})
}

func TestHedgeAttemptsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		op, calls, _ := replica(time.Second, time.Second, 10*time.Millisecond, 10*time.Millisecond)
		v, err := Hedge{Delay: 100 * time.Millisecond, Attempts: 3}.Get(t.Context(), op)
		if v != 3 || err != nil || calls.Load() != 3 {
			t.Fatalf("Get = %d, %v after %d calls; want 3, nil after 3", v, err, calls.Load())
		}
		v, err = Hedge{Delay: 100 * time.Millisecond}.Get(t.Context(), func(context.Context) (int, error) {
			time.Sleep(time.Second)
			return 7, nil
		})
		if v != 7 || err != nil {
			t.Fatalf("Get with only slow calls = %d, %v", v, err)
		}
	})
}

func TestHedgeFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		start := time.Now()
		err := Hedge{Delay: time.Second, Attempts: 3}.Do(t.Context(), func(context.Context) error {
			return errors.New("attempt " + string(rune('0'+calls.Add(1))))
		})
		// Each failure starts the next call at once instead of waiting.
		if err == nil || err.Error() != "attempt 3" || calls.Load() != 3 || time.Since(start) != 0 {
			t.Fatalf("Do = %v after %d calls and %s; want attempt 3 at once", err, calls.Load(), time.Since(start))
		}

		calls.Store(0)
		v, err := Hedge{Delay: time.Second}.Get(t.Context(), func(context.Context) (int, error) {
			if calls.Add(1) == 1 {
				return 0, errors.New("first failed")
			}
			return 2, nil
		})
		if v != 2 || err != nil {
			t.Fatalf("Get after a failure = %d, %v", v, err)
		}
	})
}

func TestHedgeStopsOnUnretryableError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		notFound := errors.New("not found")
		for _, tc := range []struct {
			name      string
			hedge     Hedge
			err       error
			wantCalls int32
		}{
			{"stop", Hedge{Delay: time.Second, Attempts: 3}, Stop(notFound), 1},
			{"stop beats Retryable", Hedge{Delay: time.Second, Attempts: 3, Retryable: func(error) bool { return true }}, Stop(notFound), 1},
			{"rejected", Hedge{Delay: time.Second, Attempts: 3}, ErrOpen, 1},
			{"custom", Hedge{Delay: time.Second, Attempts: 3, Retryable: func(err error) bool { return !errors.Is(err, notFound) }}, notFound, 1},
			{"custom retries rejections", Hedge{Delay: time.Second, Attempts: 3, Retryable: func(error) bool { return true }}, ErrOpen, 3},
		} {
			var calls atomic.Int32
			err := tc.hedge.Do(t.Context(), func(context.Context) error {
				calls.Add(1)
				return tc.err
			})
			if !errors.Is(err, tc.err) || calls.Load() != tc.wantCalls {
				t.Errorf("%s: Do = %v after %d calls, want %v after %d", tc.name, err, calls.Load(), tc.err, tc.wantCalls)
			}
		}

		// An unretryable failure of the backup cancels the slow first call
		// instead of waiting for it.
		var calls, canceled atomic.Int32
		start := time.Now()
		err := Hedge{Delay: 100 * time.Millisecond}.Do(t.Context(), func(ctx context.Context) error {
			if calls.Add(1) == 2 {
				return Stop(notFound)
			}
			<-ctx.Done()
			canceled.Add(1)
			return ctx.Err()
		})
		if !errors.Is(err, notFound) || !IsStop(err) || canceled.Load() != 1 || time.Since(start) != 100*time.Millisecond {
			t.Fatalf("Do = %v, canceled %d, after %s; want the backup's stop error at 100ms", err, canceled.Load(), time.Since(start))
		}
	})
}

func TestHedgeCallerCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		op, calls, canceled := replica(time.Hour, time.Hour, time.Hour)
		ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		_, err := Hedge{Delay: 100 * time.Millisecond, Attempts: 3}.Get(ctx, op)
		if !errors.Is(err, context.DeadlineExceeded) || calls.Load() != 2 || canceled.Load() != 2 {
			t.Fatalf("Get = %v, calls %d, canceled %d; want deadline after 2 calls", err, calls.Load(), canceled.Load())
		}
	})
}

func TestHedgePanicAndGoexit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var canceled atomic.Bool
		var calls atomic.Int32
		got := func() (v any) {
			defer func() { v = recover() }()
			_ = Hedge{Delay: 100 * time.Millisecond}.Do(t.Context(), func(ctx context.Context) error {
				if calls.Add(1) == 2 {
					panic("replica bug")
				}
				<-ctx.Done()
				canceled.Store(true)
				return ctx.Err()
			})
			return nil
		}()
		p, ok := got.(conc.Panic)
		if !ok || p.Value != "replica bug" || !strings.Contains(p.Stack, "TestHedgePanicAndGoexit") {
			t.Fatalf("panic = %#v, want the call's conc.Panic", got)
		}
		if !canceled.Load() {
			t.Fatal("Do re-panicked before the other call finished")
		}

		err := Hedge{Delay: time.Second, Attempts: 1}.Do(t.Context(), func(context.Context) error {
			runtime.Goexit()
			return nil
		})
		if !errors.Is(err, conc.ErrGoexit) {
			t.Fatalf("Goexit error = %v", err)
		}
	})
}

func TestHedgeValidation(t *testing.T) {
	for _, h := range []Hedge{{}, {Delay: -1}, {Delay: time.Second, Attempts: -1}} {
		called := false
		err := h.Do(t.Context(), func(context.Context) error { called = true; return nil })
		if err == nil || !strings.HasPrefix(err.Error(), "resil: invalid hedge: ") || called {
			t.Errorf("%+v: Do = %v, called %t", h, err, called)
		}
	}
}

func BenchmarkHedgeFirstCallSucceeds(b *testing.B) {
	h := Hedge{Delay: time.Second}
	ctx := context.Background()
	op := func(context.Context) error { return nil }
	for b.Loop() {
		_ = h.Do(ctx, op)
	}
}

func TestHedgeEndedContext(t *testing.T) {
	cause := errors.New("client left")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	calls := 0
	err := Hedge{Delay: time.Second}.Do(ctx, func(context.Context) error { calls++; return nil })
	if !errors.Is(err, cause) || calls != 0 {
		t.Fatalf("got %v after %d calls, want the cause without a call", err, calls)
	}
}
