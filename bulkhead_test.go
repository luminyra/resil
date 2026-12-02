package resil

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustBulkhead(t *testing.T, cfg BulkheadConfig) *Bulkhead {
	t.Helper()
	b, err := NewBulkhead(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// occupy takes every slot of b until the returned function is called.
func occupy(t *testing.T, b *Bulkhead, n int) (release func()) {
	t.Helper()
	done := make(chan struct{})
	var started, finished sync.WaitGroup
	for range n {
		started.Add(1)
		finished.Go(func() {
			_ = b.Do(context.Background(), func(context.Context) error {
				started.Done()
				<-done
				return nil
			})
		})
	}
	started.Wait()
	return func() { close(done); finished.Wait() }
}

func TestBulkheadRejectsWhenFull(t *testing.T) {
	b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 2})
	release := occupy(t, b, 2)
	called := false
	err := b.Do(t.Context(), func(context.Context) error { called = true; return nil })
	if !errors.Is(err, ErrFull) || !errors.Is(err, ErrRejected) || called {
		t.Fatalf("Do = %v, called %t; want ErrFull without calling op", err, called)
	}
	release()
	if v, err := b.Get(t.Context(), func(context.Context) (int, error) { return 7, nil }); v != 7 || err != nil {
		t.Fatalf("Get after release = %d, %v", v, err)
	}
}

func TestBulkheadWaitsUpToMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 1, MaxWait: time.Second})
		release := occupy(t, b, 1)

		start := time.Now()
		err := b.Do(t.Context(), func(context.Context) error { return nil })
		if !errors.Is(err, ErrFull) || time.Since(start) != time.Second {
			t.Fatalf("Do = %v after %s, want ErrFull after 1s", err, time.Since(start))
		}

		got := make(chan error)
		go func() { got <- b.Do(t.Context(), func(context.Context) error { return nil }) }()
		time.Sleep(500 * time.Millisecond)
		release()
		if err := <-got; err != nil {
			t.Fatalf("waiting Do = %v, want a slot", err)
		}
	})
}

func TestBulkheadCallerGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 1, MaxWait: time.Minute})
		release := occupy(t, b, 1)
		defer release()
		cause := errors.New("request gone")
		ctx, cancel := context.WithCancelCause(t.Context())
		time.AfterFunc(time.Second, func() { cancel(cause) })
		if err := b.Do(ctx, func(context.Context) error { return nil }); !errors.Is(err, cause) || errors.Is(err, ErrRejected) {
			t.Fatalf("Do = %v, want the caller's cause", err)
		}
	})
}

func TestBulkheadSkipsEndedContext(t *testing.T) {
	// A free slot does not matter once the caller has given up.
	b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 1})
	cause := errors.New("request gone")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(cause)
	if err := b.Do(ctx, func(context.Context) error { t.Error("op ran with an ended context"); return nil }); !errors.Is(err, cause) {
		t.Fatalf("Do = %v, want the caller's cause", err)
	}
	if err := b.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Do after an ended context = %v, want the slot still free", err)
	}
}

func TestBulkheadReleasesOnAbnormalExit(t *testing.T) {
	b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 1})
	func() {
		defer func() { _ = recover() }()
		_ = b.Do(t.Context(), func(context.Context) error { panic("boom") })
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = b.Do(t.Context(), func(context.Context) error { runtime.Goexit(); return nil })
	}()
	<-done
	if err := b.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("Do after panic and Goexit = %v, want a free slot", err)
	}
}

func TestBulkheadConfigValidation(t *testing.T) {
	for _, cfg := range []BulkheadConfig{{}, {MaxConcurrent: -1}, {MaxConcurrent: 1, MaxWait: -1}} {
		if _, err := NewBulkhead(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid bulkhead config: ") {
			t.Errorf("NewBulkhead(%+v) = %v", cfg, err)
		}
	}
}

func TestRejectionsAreNotRetriedOrCounted(t *testing.T) {
	b := mustBulkhead(t, BulkheadConfig{MaxConcurrent: 1})
	release := occupy(t, b, 1)
	defer release()
	breaker, err := NewBreaker(BreakerConfig{Failures: 1})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	err = Retry{Attempts: 3, Delay: time.Nanosecond}.Do(t.Context(), func(ctx context.Context) error {
		attempts++
		return breaker.Do(ctx, func(ctx context.Context) error {
			return b.Do(ctx, func(context.Context) error { return nil })
		})
	})
	if !errors.Is(err, ErrFull) || attempts != 1 {
		t.Fatalf("Retry = %v after %d attempts, want ErrFull after 1", err, attempts)
	}
	if s := breaker.State(); s != Closed {
		t.Fatalf("breaker state = %s, want closed: a rejection is not a failure", s)
	}
	if ErrOpen.Error() != "resil: breaker is open" || ErrFull.Error() != "resil: bulkhead is full" {
		t.Fatalf("messages = %q, %q", ErrOpen, ErrFull)
	}
}

func BenchmarkBulkhead(b *testing.B) {
	bh, err := NewBulkhead(BulkheadConfig{MaxConcurrent: 64})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	op := func(context.Context) error { return nil }
	for b.Loop() {
		_ = bh.Do(ctx, op)
	}
}
