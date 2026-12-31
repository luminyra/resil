package resil

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustBreaker(t testing.TB, cfg BreakerConfig) *Breaker {
	t.Helper()
	b, err := NewBreaker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fail(context.Context) error    { return errBoom }
func succeed(context.Context) error { return nil }

func run(b *Breaker, ctx context.Context, op func(context.Context) error, n int) {
	for range n {
		b.Do(ctx, op)
	}
}

func TestBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{Failures: 3})
	ctx := t.Context()
	run(b, ctx, fail, 2)
	b.Do(ctx, succeed) // resets the streak
	run(b, ctx, fail, 2)
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s", s)
	}
	b.Do(ctx, fail)
	if s := b.State(); s != Open {
		t.Fatalf("state = %s", s)
	}
	called := false
	err := b.Do(ctx, func(context.Context) error { called = true; return nil })
	if !errors.Is(err, ErrOpen) || called {
		t.Fatalf("open breaker: err = %v, called = %v", err, called)
	}
}

func TestBreakerDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{})
		run(b, t.Context(), fail, DefaultFailures)
		if s := b.State(); s != Open {
			t.Fatalf("state = %s", s)
		}
		time.Sleep(DefaultCooldown - time.Nanosecond)
		if s := b.State(); s != Open {
			t.Fatalf("state = %s", s)
		}
		time.Sleep(time.Nanosecond)
		if s := b.State(); s != HalfOpen {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerHalfOpenProbe(t *testing.T) {
	for _, tt := range []struct {
		probe func(context.Context) error
		want  State
	}{
		{succeed, Closed},
		{fail, Open},
	} {
		t.Run(tt.want.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second})
				ctx := t.Context()
				b.Do(ctx, fail)
				time.Sleep(time.Second)

				started, release := make(chan struct{}), make(chan struct{})
				go b.Do(ctx, func(ctx context.Context) error {
					close(started)
					<-release
					return tt.probe(ctx)
				})
				<-started
				if err := b.Do(ctx, succeed); !errors.Is(err, ErrOpen) {
					t.Fatalf("second call during probe: err = %v", err)
				}
				close(release)
				synctest.Wait()
				if s := b.State(); s != tt.want {
					t.Fatalf("state after probe = %s, want %s", s, tt.want)
				}
			})
		})
	}
}

func TestBreakerLongProbeAllowsAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: 10 * time.Second})
		b.Do(t.Context(), fail)
		time.Sleep(10 * time.Second)
		long, err := b.Allow()
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(6 * time.Second)
		_, err = b.Allow()
		if oe, ok := errors.AsType[*OpenError](err); !ok || oe.RetryAfter != 4*time.Second {
			t.Fatalf("while the probe runs: %v", err)
		}
		time.Sleep(4 * time.Second)
		second, err := b.Allow()
		if err != nil {
			t.Fatalf("second probe: %v", err)
		}
		if _, err := b.Allow(); !errors.Is(err, ErrOpen) {
			t.Fatalf("third probe: %v", err)
		}
		second.Success()
		long.Failure()
		if s := b.State(); s != Closed {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerIgnoredProbeAllowsAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second})
		b.Do(t.Context(), fail)
		time.Sleep(time.Second)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		b.Do(ctx, func(ctx context.Context) error { return ctx.Err() })
		if s := b.State(); s != HalfOpen {
			t.Fatalf("state = %s", s)
		}
		if err := b.Do(t.Context(), succeed); err != nil {
			t.Fatalf("second probe: %v", err)
		}
		if s := b.State(); s != Closed {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerIgnoresCallerCancellation(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{Failures: 1})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b.Do(ctx, func(ctx context.Context) error { return fmt.Errorf("request: %w", ctx.Err()) })
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s", s)
	}
	// The same error with a live caller context is a failure.
	b.Do(t.Context(), func(context.Context) error { return context.Canceled })
	if s := b.State(); s != Open {
		t.Fatalf("state = %s", s)
	}
}

func TestBreakerIgnoresCallerCancellationCause(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{Failures: 1})
	cause := errors.New("shutting down")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	// Operations report the cause of their context, as Limiter, Bulkhead
	// and conc.Semaphore do.
	b.Do(ctx, func(ctx context.Context) error { return fmt.Errorf("request: %w", context.Cause(ctx)) })
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s after the caller's cause, want closed", s)
	}
	// The same error with a live caller context is a failure.
	b.Do(t.Context(), func(context.Context) error { return cause })
	if s := b.State(); s != Open {
		t.Fatalf("state = %s", s)
	}
}

func TestBreakerCountsTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{Failures: 1})
		b.Do(t.Context(), func(ctx context.Context) error {
			return Timeout(time.Second).Do(ctx, func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})
		})
		if s := b.State(); s != Open {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerCustomIsFailure(t *testing.T) {
	notFound := errors.New("not found")
	b := mustBreaker(t, BreakerConfig{Failures: 1, IsFailure: func(err error) bool { return err != notFound }})
	b.Do(t.Context(), func(context.Context) error { return notFound })
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s", s)
	}
	// A caller's cancellation is not counted, even if IsFailure would count it.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b.Do(ctx, func(ctx context.Context) error { return ctx.Err() })
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s", s)
	}
	b.Do(t.Context(), fail)
	if s := b.State(); s != Open {
		t.Fatalf("state = %s", s)
	}
}

func TestBreakerPanicCountsAsFailure(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{Failures: 1})
	func() {
		defer func() {
			if r := recover(); r != "oops" {
				t.Fatalf("recovered %v", r)
			}
		}()
		b.Do(t.Context(), func(context.Context) error { panic("oops") })
	}()
	if s := b.State(); s != Open {
		t.Fatalf("state = %s", s)
	}
}

func TestBreakerIgnoresStaleCompletions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second})
		ctx := t.Context()
		release := make(chan struct{})
		// A slow call starts while the breaker is closed.
		go b.Do(ctx, func(context.Context) error { <-release; return errBoom })
		synctest.Wait()

		b.Do(ctx, fail)         // opens the breaker
		time.Sleep(time.Second) // half-open
		b.Do(ctx, succeed)      // probe closes it
		close(release)          // the slow failure arrives late
		synctest.Wait()
		if s := b.State(); s != Closed {
			t.Fatalf("stale failure changed state to %s", s)
		}
	})
}

func TestBreakerGetReturnsValue(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{})
	v, err := b.Get(t.Context(), func(context.Context) (int, error) { return 9, nil })
	if v != 9 || err != nil {
		t.Fatalf("got %d, %v", v, err)
	}
}

func TestBreakerOnStateChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var changes []string
		b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second, OnStateChange: func(from, to State) {
			changes = append(changes, from.String()+"→"+to.String())
		}})
		ctx := t.Context()
		b.Do(ctx, fail)
		time.Sleep(time.Second)
		b.Do(ctx, fail)
		time.Sleep(time.Second)
		b.Do(ctx, succeed)
		want := "[closed→open open→half-open half-open→open open→half-open half-open→closed]"
		if got := fmt.Sprint(changes); got != want {
			t.Fatalf("changes = %s, want %s", got, want)
		}
	})
}

func TestBreakerFailureRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{FailureRate: 0.5, Window: 10 * time.Second, MinRequests: 10})
		ctx := t.Context()
		run(b, ctx, fail, 9) // below MinRequests
		if s := b.State(); s != Closed {
			t.Fatalf("state = %s", s)
		}
		b.Do(ctx, fail)
		if s := b.State(); s != Open {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerFailureRateBelowThreshold(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{FailureRate: 0.5, Window: time.Minute})
	ctx := t.Context()
	for range 50 {
		b.Do(ctx, succeed)
		b.Do(ctx, succeed)
		b.Do(ctx, fail) // one in three
	}
	if s := b.State(); s != Closed {
		t.Fatalf("state = %s", s)
	}
}

func TestBreakerFailureRateWindowSlides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{FailureRate: 0.5, Window: 10 * time.Second, MinRequests: 4})
		ctx := t.Context()
		run(b, ctx, fail, 3)
		time.Sleep(10 * time.Second) // the failures expire
		run(b, ctx, succeed, 3)
		b.Do(ctx, fail) // 1 of 4
		if s := b.State(); s != Closed {
			t.Fatalf("state = %s", s)
		}
		time.Sleep(5 * time.Second) // half the window: the four calls above still count
		run(b, ctx, fail, 2)        // 3 of 6
		if s := b.State(); s != Open {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestWindowExpiresBucketsOneAtATime(t *testing.T) {
	start := time.Unix(0, 0)
	w := newWindow(10 * time.Second)
	for i := range 10 {
		w.add(start.Add(time.Duration(i)*time.Second), i%2 == 0)
	}
	if total, failed := w.add(start.Add(10*time.Second), false); total != 10 || failed != 4 {
		t.Fatalf("total, failed = %d, %d; want the first bucket expired", total, failed)
	}
	if total, failed := w.add(start.Add(13500*time.Millisecond), false); total != 8 || failed != 3 {
		t.Fatalf("total, failed = %d, %d", total, failed)
	}
	if total, _ := w.add(start.Add(time.Hour), false); total != 1 {
		t.Fatalf("total after a long pause = %d", total)
	}
}

func TestBreakerFailureRateResetsOnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{FailureRate: 0.5, Window: time.Minute, MinRequests: 2, Cooldown: time.Second})
		ctx := t.Context()
		run(b, ctx, fail, 2)
		time.Sleep(time.Second)
		b.Do(ctx, succeed) // closes
		b.Do(ctx, fail)    // 1 of 1, below MinRequests
		if s := b.State(); s != Closed {
			t.Fatalf("state = %s", s)
		}
	})
}

func TestBreakerConcurrentUse(t *testing.T) {
	b := mustBreaker(t, BreakerConfig{FailureRate: 0.9, Window: time.Second, Cooldown: time.Millisecond})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 1000 {
				if (g+i)%3 == 0 {
					b.Do(t.Context(), fail)
				} else {
					b.Do(t.Context(), succeed)
				}
				b.State()
			}
		})
	}
	wg.Wait()
}

func TestBreakerConfigValidation(t *testing.T) {
	tests := []BreakerConfig{
		{Failures: -1},
		{Cooldown: -1},
		{FailureRate: 0.5},                             // no window
		{FailureRate: 0.5, Window: 5},                  // window shorter than one bucket per ns
		{FailureRate: 1.5, Window: time.Second},        // rate out of range
		{FailureRate: math.NaN(), Window: time.Second}, // NaN
		{Window: time.Second},                          // no rate
		{MinRequests: 5},                               // no rate
		{FailureRate: 0.5, Window: time.Second, MinRequests: -1},
		{Failures: 3, FailureRate: 0.5, Window: time.Second},
	}
	for _, cfg := range tests {
		if _, err := NewBreaker(cfg); err == nil {
			t.Errorf("%+v: no error", cfg)
		}
	}
}

func TestStateString(t *testing.T) {
	for s, want := range map[State]string{Closed: "closed", Open: "open", HalfOpen: "half-open", 7: "State(7)"} {
		if s.String() != want {
			t.Errorf("%d.String() = %q, want %q", int(s), s, want)
		}
	}
}

func BenchmarkBreakerClosed(b *testing.B) {
	for _, cfg := range []struct {
		name string
		cfg  BreakerConfig
	}{
		{"failures", BreakerConfig{}},
		{"rate", BreakerConfig{FailureRate: 0.5, Window: 10 * time.Second}},
	} {
		b.Run(cfg.name, func(b *testing.B) {
			br := mustBreaker(b, cfg.cfg)
			ctx := b.Context()
			op := func(context.Context) (int, error) { return 1, nil }
			for b.Loop() {
				br.Get(ctx, op)
			}
		})
	}
}

func BenchmarkBreakerOpen(b *testing.B) {
	br := mustBreaker(b, BreakerConfig{Failures: 1, Cooldown: time.Hour})
	ctx := b.Context()
	br.Do(ctx, fail)
	op := func(context.Context) (int, error) { return 1, nil }
	for b.Loop() {
		br.Get(ctx, op)
	}
}

func BenchmarkBreakerClosedParallel(b *testing.B) {
	br := mustBreaker(b, BreakerConfig{})
	ctx := b.Context()
	op := func(context.Context) (int, error) { return 1, nil }
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			br.Get(ctx, op)
		}
	})
}

func TestBreakerCallbackPanicReleasesProbe(t *testing.T) {
	recovered := func(fn func()) (v any) {
		defer func() { v = recover() }()
		fn()
		return nil
	}
	t.Run("OnStateChange", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var isBroken bool
			b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second, OnStateChange: func(from, to State) {
				if to == HalfOpen && !isBroken {
					isBroken = true
					panic("logger bug")
				}
			}})
			b.Do(t.Context(), fail)
			time.Sleep(time.Second)
			// The call that moves the breaker to half-open panics in the
			// callback before running op.
			ran := false
			if got := recovered(func() { b.Do(t.Context(), func(context.Context) error { ran = true; return nil }) }); got != "logger bug" || ran {
				t.Fatalf("panic = %v, op ran %t", got, ran)
			}
			if err := b.Do(t.Context(), succeed); err != nil {
				t.Fatalf("next probe = %v, want it let through", err)
			}
			if s := b.State(); s != Closed {
				t.Fatalf("state = %s, want closed", s)
			}
		})
	})
	t.Run("IsFailure", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			isBroken := false
			b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: time.Second, IsFailure: func(error) bool {
				if isBroken {
					panic("classifier bug")
				}
				return true
			}})
			b.Do(t.Context(), fail)
			time.Sleep(time.Second)
			isBroken = true
			if got := recovered(func() { b.Do(t.Context(), fail) }); got != "classifier bug" {
				t.Fatalf("panic = %v", got)
			}
			isBroken = false
			if s := b.State(); s != HalfOpen {
				t.Fatalf("state = %s, want half-open: the probe was not counted", s)
			}
			if err := b.Do(t.Context(), succeed); err != nil {
				t.Fatalf("next probe = %v, want it let through", err)
			}
		})
	})
}

func TestBreakerOpenErrorDetails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBreaker(t, BreakerConfig{Failures: 1, Cooldown: 10 * time.Second})
		b.Do(t.Context(), fail)
		time.Sleep(3 * time.Second)

		err := b.Do(t.Context(), succeed)
		if !errors.Is(err, ErrOpen) || !errors.Is(err, ErrRejected) {
			t.Fatalf("err = %v, want ErrOpen and ErrRejected", err)
		}
		if err.Error() != ErrOpen.Error() {
			t.Fatalf("message = %q, want %q", err.Error(), ErrOpen.Error())
		}
		oe, ok := errors.AsType[*OpenError](err)
		if !ok || oe.State != Open || oe.RetryAfter != 7*time.Second {
			t.Fatalf("open error = %+v (ok=%t), want Open / 7s", oe, ok)
		}

		// After cooldown, a second concurrent call sees HalfOpen with Cooldown RetryAfter.
		time.Sleep(7 * time.Second)
		permit, err := b.Allow()
		if err != nil {
			t.Fatalf("probe Allow = %v", err)
		}
		_, err = b.Allow()
		oe, ok = errors.AsType[*OpenError](err)
		if !ok || !errors.Is(err, ErrOpen) || oe.State != HalfOpen || oe.RetryAfter != 10*time.Second {
			t.Fatalf("half-open reject = %+v (ok=%t), want HalfOpen / 10s", oe, ok)
		}
		permit.Success()
		if s := b.State(); s != Closed {
			t.Fatalf("state after permit.Success = %s, want closed", s)
		}
	})
}

func TestBreakerClassify(t *testing.T) {
	errRateLimit := errors.New("429")
	errBadReq := errors.New("400")
	b := mustBreaker(t, BreakerConfig{
		FailureRate: 0.5,
		Window:      time.Second,
		MinRequests: 4,
		Classify: func(err error) Outcome {
			switch {
			case errors.Is(err, errRateLimit):
				return OutcomeIgnore
			case errors.Is(err, errBadReq):
				return OutcomeSuccess
			default:
				return OutcomeFailure
			}
		},
	})
	ctx := t.Context()
	// Ignored errors neither count toward MinRequests nor dilute the failure rate.
	for range 10 {
		b.Do(ctx, func(context.Context) error { return errRateLimit })
	}
	if s := b.State(); s != Closed {
		t.Fatalf("state after ignored errors = %s, want closed", s)
	}
	// Two 400s (success) + two 500s (failure) reach MinRequests=4 and 50% rate -> Open.
	b.Do(ctx, func(context.Context) error { return errBadReq })
	b.Do(ctx, func(context.Context) error { return errBadReq })
	b.Do(ctx, fail)
	if s := b.State(); s != Closed {
		t.Fatalf("state after 3 counted calls = %s, want closed", s)
	}
	b.Do(ctx, fail)
	if s := b.State(); s != Open {
		t.Fatalf("state after 4 counted calls (50%% fail) = %s, want open", s)
	}
}

func TestBreakerValidateClassifyConflict(t *testing.T) {
	cfg := BreakerConfig{
		IsFailure: func(error) bool { return true },
		Classify:  func(error) Outcome { return OutcomeFailure },
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error when both IsFailure and Classify are set")
	}
}

func TestBreakerAllowAndPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var broken bool
		b := mustBreaker(t, BreakerConfig{
			Failures: 2,
			Cooldown: time.Second,
			OnStateChange: func(from, to State) {
				if to == HalfOpen && !broken {
					broken = true
					panic("callback panic")
				}
			},
		})
		// Zero permit is a safe no-op.
		var zero BreakerPermit
		zero.Success()
		zero.Failure()
		zero.Ignore()

		// Duplicate calls on a permit (and copies) only count once.
		p1, err := b.Allow()
		if err != nil {
			t.Fatalf("Allow 1: %v", err)
		}
		p1Copy := p1
		p1.Failure()
		p1.Failure()
		p1Copy.Failure()
		if s := b.State(); s != Closed {
			t.Fatalf("state after duplicate Failure on single permit = %s, want closed", s)
		}

		p2, err := b.Allow()
		if err != nil {
			t.Fatalf("Allow 2: %v", err)
		}
		p2.Failure()
		if s := b.State(); s != Open {
			t.Fatalf("state after 2nd failure = %s, want open", s)
		}

		// OnStateChange panic in Allow releases the half-open probe slot cleanly.
		time.Sleep(time.Second)
		func() {
			defer func() { _ = recover() }()
			_, _ = b.Allow()
		}()
		p3, err := b.Allow()
		if err != nil {
			t.Fatalf("Allow after callback panic: %v", err)
		}
		// Ignore releases half-open probe without closing or reopening.
		p3.Ignore()
		if s := b.State(); s != HalfOpen {
			t.Fatalf("state after probe Ignore = %s, want half-open", s)
		}
		p4, err := b.Allow()
		if err != nil {
			t.Fatalf("Allow after probe Ignore: %v", err)
		}
		p4.Success()
		if s := b.State(); s != Closed {
			t.Fatalf("state after probe Success = %s, want closed", s)
		}
	})
}
