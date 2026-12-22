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

func mustLimiter(t testing.TB, cfg LimiterConfig) *Limiter {
	t.Helper()
	l, err := NewLimiter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestLimiterBurstThenRejects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 1, Burst: 3})
		for i := range 3 {
			if !l.Allow() {
				t.Fatalf("Allow %d = false, want the burst to be available", i+1)
			}
		}
		if l.Allow() {
			t.Fatal("Allow after the burst = true")
		}
		called := false
		err := l.Do(t.Context(), func(context.Context) error { called = true; return nil })
		if !errors.Is(err, ErrLimited) || !errors.Is(err, ErrRejected) || called {
			t.Fatalf("Do = %v, called %t; want ErrLimited without calling op", err, called)
		}
		if err.Error() != "resil: rate limit exceeded" {
			t.Fatalf("message = %q", err)
		}
	})
}

func TestLimiterRefillsUpToBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 2, Burst: 2})
		l.Allow()
		l.Allow()
		time.Sleep(500 * time.Millisecond) // one token at 2 per second
		if !l.Allow() || l.Allow() {
			t.Fatal("after 500ms, want exactly one token")
		}
		time.Sleep(time.Hour)
		for i := range 2 {
			if !l.Allow() {
				t.Fatalf("Allow %d after an hour = false", i+1)
			}
		}
		if l.Allow() {
			t.Fatal("an hour of quiet earned more than Burst tokens")
		}
	})
}

func TestLimiterPer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 2, Per: time.Minute})
		if !l.Allow() || l.Allow() {
			t.Fatal("want one token at start: Burst defaults to 1")
		}
		time.Sleep(29 * time.Second)
		if l.Allow() {
			t.Fatal("token after 29s, want one every 30s")
		}
		time.Sleep(time.Second)
		if !l.Allow() {
			t.Fatal("no token after 30s")
		}
	})
}

func TestLimiterWaitsInArrivalOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 10, MaxWait: time.Second})
		start := time.Now()
		if err := l.Do(t.Context(), func(context.Context) error { return nil }); err != nil || time.Since(start) != 0 {
			t.Fatalf("first Do = %v after %s, want the token at once", err, time.Since(start))
		}

		ran := make(chan time.Duration, 3)
		for range 3 {
			go l.Do(t.Context(), func(context.Context) error { ran <- time.Since(start); return nil })
			synctest.Wait() // the goroutine is queued before the next one starts
		}
		for i := range 3 {
			want := time.Duration(i+1) * 100 * time.Millisecond
			if got := <-ran; got != want {
				t.Fatalf("call %d ran at %s, want %s", i+1, got, want)
			}
		}
	})
}

func TestLimiterRejectsAtOnceBeyondMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 1, MaxWait: 500 * time.Millisecond})
		l.Allow()
		start := time.Now()
		if _, err := l.Get(t.Context(), func(context.Context) (int, error) { return 1, nil }); !errors.Is(err, ErrLimited) || time.Since(start) != 0 {
			t.Fatalf("Get = %v after %s, want ErrLimited at once: the token is 1s away", err, time.Since(start))
		}
		time.Sleep(600 * time.Millisecond)
		if v, err := l.Get(t.Context(), func(context.Context) (int, error) { return 7, nil }); v != 7 || err != nil || time.Since(start) != time.Second {
			t.Fatalf("Get = %d, %v at %s; want 7 after waiting until 1s", v, err, time.Since(start))
		}
	})
}

func TestLimiterCallerGivesUpReturnsToken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 1, MaxWait: time.Minute})
		l.Allow()
		cause := errors.New("request gone")
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(300*time.Millisecond, func() { cancel(cause) })
		if err := l.Do(ctx, func(context.Context) error { t.Error("op ran"); return nil }); !errors.Is(err, cause) || errors.Is(err, ErrRejected) {
			t.Fatalf("Do = %v, want the caller's cause", err)
		}
		time.Sleep(700 * time.Millisecond)
		if !l.Allow() {
			t.Fatal("no token at 1s: the cancelled call kept its reservation")
		}
	})
}

func TestLimiterRejectsWaitPastDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 1, MaxWait: time.Minute})
		l.Allow()
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		start := time.Now()
		if err := l.Do(ctx, func(context.Context) error { t.Error("op ran"); return nil }); !errors.Is(err, ErrLimited) || time.Since(start) != 0 {
			t.Fatalf("Do = %v after %s, want ErrLimited at once", err, time.Since(start))
		}
		// The rejected call booked nothing: the next token is still due at 1s.
		time.Sleep(time.Second)
		if !l.Allow() {
			t.Fatal("no token at 1s: the call that could not wait kept a reservation")
		}
		// A deadline far enough away lets the call wait.
		ctx, cancel = context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		if err := l.Do(ctx, func(context.Context) error { return nil }); err != nil || time.Since(start) != 2*time.Second {
			t.Fatalf("Do = %v after %s, want nil after waiting 1s", err, time.Since(start))
		}
	})
}

func TestLimiterTinyRate(t *testing.T) {
	for _, cfg := range []LimiterConfig{{Rate: 1e-12}, {Rate: 1, Per: time.Hour, Burst: math.MaxInt}} {
		if _, err := NewLimiter(cfg); err == nil || !strings.Contains(err.Error(), "refill") {
			t.Errorf("NewLimiter(%+v) = %v, want a refill error", cfg, err)
		}
	}
	if _, err := NewLimiter(LimiterConfig{Rate: 1, Per: 24 * time.Hour, Burst: 365 * 50}); err != nil {
		t.Errorf("rejected a 50-year bucket: %v", err)
	}
}

func TestLimiterSkipsEndedContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustLimiter(t, LimiterConfig{Rate: 1})
		cause := errors.New("request gone")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := l.Do(ctx, func(context.Context) error { t.Error("op ran with an ended context"); return nil }); !errors.Is(err, cause) {
			t.Fatalf("Do = %v, want the caller's cause", err)
		}
		if !l.Allow() {
			t.Fatal("an ended context used up the token")
		}
	})
}

func TestLimiterReturnsOpError(t *testing.T) {
	l := mustLimiter(t, LimiterConfig{Rate: 1})
	boom := errors.New("boom")
	if err := l.Do(t.Context(), func(context.Context) error { return boom }); err != boom {
		t.Fatalf("Do = %v, want op's error unchanged", err)
	}
}

func TestLimiterConfigValidation(t *testing.T) {
	for _, cfg := range []LimiterConfig{
		{},
		{Rate: -1},
		{Rate: math.NaN()},
		{Rate: math.Inf(1)},
		{Rate: 1, Per: -1},
		{Rate: 1, Burst: -1},
		{Rate: 1, MaxWait: -1},
	} {
		if _, err := NewLimiter(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid limiter config: ") {
			t.Errorf("NewLimiter(%+v) = %v", cfg, err)
		}
	}
}

func TestLimitsAreNotRetriedOrCounted(t *testing.T) {
	l := mustLimiter(t, LimiterConfig{Rate: 1, Per: time.Hour})
	l.Allow()
	breaker, err := NewBreaker(BreakerConfig{Failures: 1})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	err = Retry{Attempts: 3, Delay: time.Nanosecond}.Do(t.Context(), func(ctx context.Context) error {
		attempts++
		return breaker.Do(ctx, func(ctx context.Context) error {
			return l.Do(ctx, func(context.Context) error { return nil })
		})
	})
	if !errors.Is(err, ErrLimited) || attempts != 1 {
		t.Fatalf("Retry = %v after %d attempts, want ErrLimited after 1", err, attempts)
	}
	if s := breaker.State(); s != Closed {
		t.Fatalf("breaker state = %s, want closed: a rejection is not a failure", s)
	}
}

func BenchmarkLimiterAllowed(b *testing.B) {
	l := mustLimiter(b, LimiterConfig{Rate: 1e12, Burst: 1 << 20})
	ctx := b.Context()
	op := func(context.Context) error { return nil }
	for b.Loop() {
		_ = l.Do(ctx, op)
	}
}

func BenchmarkLimiterRejected(b *testing.B) {
	l := mustLimiter(b, LimiterConfig{Rate: 1, Per: time.Hour})
	l.Allow()
	ctx := b.Context()
	op := func(context.Context) error { return nil }
	for b.Loop() {
		_ = l.Do(ctx, op)
	}
}

func BenchmarkLimiterAllowedParallel(b *testing.B) {
	l := mustLimiter(b, LimiterConfig{Rate: 1e12, Burst: 1 << 20})
	ctx := b.Context()
	op := func(context.Context) error { return nil }
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = l.Do(ctx, op)
		}
	})
}

// Validate reports each problem on its own, for conf to list them.
func TestLimiterConfigValidate(t *testing.T) {
	if err := (LimiterConfig{Rate: 1}).Validate(); err != nil {
		t.Fatal(err)
	}
	err := LimiterConfig{Burst: -1}.Validate()
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok || len(joined.Unwrap()) != 2 || strings.Contains(err.Error(), "resil:") {
		t.Fatalf("err = %v", err)
	}
}

// Waiting calls that give up while others wait behind them must not hand
// the times those hold to new calls.
func TestLimitersKeepBurstWhenWaitersGiveUp(t *testing.T) {
	cfg := LimiterConfig{Rate: 1, MaxWait: time.Hour}
	for _, name := range []string{"Limiter", "KeyedLimiter"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				do := mustLimiter(t, cfg).Do
				if name == "KeyedLimiter" {
					k := mustKeyed(t, cfg, 10)
					do = func(ctx context.Context, op func(context.Context) error) error { return k.Do(ctx, "k", op) }
				}
				start := time.Now()
				starts := make(chan time.Duration, 20)
				call := func(ctx context.Context) {
					go do(ctx, func(context.Context) error { starts <- time.Since(start); return nil })
					synctest.Wait() // it ran or waits before the next call
				}
				call(t.Context())
				var quit []context.CancelFunc
				for range 9 {
					ctx, cancel := context.WithCancel(t.Context())
					quit = append(quit, cancel)
					call(ctx)
				}
				call(t.Context()) // due at 10s
				time.Sleep(900 * time.Millisecond)
				for _, cancel := range quit { // each just before its token, and a new call in its place
					cancel()
					synctest.Wait()
					call(t.Context())
					time.Sleep(time.Second)
				}
				time.Sleep(time.Minute)
				synctest.Wait()
				close(starts)
				last, n := -time.Second, 0
				for at := range starts {
					if at-last < time.Second {
						t.Errorf("calls started at %s and %s, want 1s apart", last, at)
					}
					last, n = at, n+1
				}
				if n != 11 {
					t.Errorf("%d calls ran, want 11", n)
				}
			})
		})
	}
}
