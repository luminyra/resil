package resil

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustBudget(t testing.TB, cfg RetryBudgetConfig) *RetryBudget {
	t.Helper()
	b, err := NewRetryBudget(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// withdrawals counts how many withdrawals succeed in a row.
func withdrawals(b *RetryBudget) int {
	n := 0
	for b.Withdraw() {
		n++
	}
	return n
}

func TestRetryBudgetDefaultFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBudget(t, RetryBudgetConfig{})
		// No requests yet: only the floor, 10 a second over 10 seconds.
		if n := withdrawals(b); n != 100 {
			t.Fatalf("withdrawals with no requests = %d, want 100", n)
		}
		for range 50 {
			b.Deposit()
		}
		if n := withdrawals(b); n != 10 {
			t.Fatalf("withdrawals after 50 requests = %d, want 20%% of them", n)
		}
	})
}

func TestRetryBudgetRatio(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBudget(t, RetryBudgetConfig{Ratio: 0.25, MinPerSecond: NoMinRetries, Window: time.Second})
		if b.Withdraw() {
			t.Fatal("withdrawal with no requests and no floor")
		}
		for range 8 {
			b.Deposit()
		}
		if n := withdrawals(b); n != 2 {
			t.Fatalf("withdrawals after 8 requests = %d, want 2", n)
		}
		// The window slides in tenths: the requests expire after a second.
		time.Sleep(900 * time.Millisecond)
		for range 4 {
			b.Deposit()
		}
		if n := withdrawals(b); n != 1 {
			t.Fatalf("withdrawals = %d, want 1: 12 requests, 2 retries in the window", n)
		}
		time.Sleep(100 * time.Millisecond)
		if n := withdrawals(b); n != 0 {
			t.Fatalf("withdrawals = %d, want 0: 4 requests and 1 retry left in the window", n)
		}
		time.Sleep(time.Hour)
		if b.Withdraw() {
			t.Fatal("withdrawal after an hour of no requests")
		}
	})
}

func TestRetryBudgetConcurrent(t *testing.T) {
	b := mustBudget(t, RetryBudgetConfig{Ratio: 0.1, MinPerSecond: NoMinRetries, Window: time.Hour})
	var wg sync.WaitGroup
	var mu sync.Mutex
	granted := 0
	for range 8 {
		wg.Go(func() {
			n := 0
			for range 1000 {
				b.Deposit()
				if b.Withdraw() {
					n++
				}
			}
			mu.Lock()
			granted += n
			mu.Unlock()
		})
	}
	wg.Wait()
	if granted < 790 || granted > 810 {
		t.Fatalf("granted %d retries for 8000 requests at 10%%, want about 800", granted)
	}
}

func TestRetryWithBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget := mustBudget(t, RetryBudgetConfig{Ratio: 1, MinPerSecond: NoMinRetries})
		r := Retry{Attempts: 5, Delay: time.Millisecond, Budget: budget}
		calls := 0
		err := r.Do(t.Context(), func(context.Context) error { calls++; return errBoom })
		if err != errBoom || calls != 2 {
			t.Fatalf("Do = %v after %d calls, want errBoom after 2: one request buys one retry", err, calls)
		}
		calls = 0
		if err := r.Do(t.Context(), func(context.Context) error { calls++; return nil }); err != nil || calls != 1 {
			t.Fatalf("Do = %v after %d calls", err, calls)
		}
		// The successful call left one unused retry for the next.
		calls = 0
		r.Do(t.Context(), func(context.Context) error { calls++; return errBoom })
		if calls != 3 {
			t.Fatalf("calls = %d, want 3", calls)
		}
	})
}

func TestRetryBudgetConfigValidation(t *testing.T) {
	for _, cfg := range []RetryBudgetConfig{
		{Ratio: -0.1},
		{Ratio: math.NaN()},
		{Ratio: math.Inf(1)},
		{MinPerSecond: -2},
		{MinPerSecond: math.Inf(1)},
		{Window: 5},
	} {
		if _, err := NewRetryBudget(cfg); err == nil || !strings.HasPrefix(err.Error(), "resil: invalid retry budget config: ") {
			t.Errorf("NewRetryBudget(%+v) = %v", cfg, err)
		}
	}
	if err := (RetryBudgetConfig{MinPerSecond: NoMinRetries}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkRetryBudget(b *testing.B) {
	budget := mustBudget(b, RetryBudgetConfig{})
	b.Run("deposit", func(b *testing.B) {
		for b.Loop() {
			budget.Deposit()
		}
	})
	b.Run("withdraw", func(b *testing.B) {
		for b.Loop() {
			budget.Withdraw()
		}
	})
	b.Run("parallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				budget.Deposit()
				budget.Withdraw()
			}
		})
	})
}
