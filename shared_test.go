package resil

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"
)

// countingStore wraps a CounterStore, counts its calls and can fail them.
type countingStore struct {
	CounterStore
	adds, loads atomic.Int64
	failAdd     atomic.Pointer[error]
	failLoad    atomic.Pointer[error]
	block       chan struct{} // when set, calls wait for it or their context
}

func newCountingStore() *countingStore {
	return &countingStore{CounterStore: NewMemoryCounterStore()}
}

func (s *countingStore) wait(ctx context.Context) error {
	if s.block == nil {
		return nil
	}
	select {
	case <-s.block:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *countingStore) Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	s.adds.Add(1)
	if err := s.failAdd.Load(); err != nil {
		return 0, *err
	}
	if err := s.wait(ctx); err != nil {
		return 0, err
	}
	return s.CounterStore.Add(ctx, key, n, ttl)
}

func (s *countingStore) Load(ctx context.Context, key string) (int64, error) {
	s.loads.Add(1)
	if err := s.failLoad.Load(); err != nil {
		return 0, *err
	}
	return s.CounterStore.Load(ctx, key)
}

func (s *countingStore) fail(err error) { s.failAdd.Store(&err); s.failLoad.Store(&err) }
func (s *countingStore) heal()          { s.failAdd.Store(nil); s.failLoad.Store(nil) }

func mustShared(t testing.TB, store CounterStore, cfg SharedLimiterConfig) *SharedLimiter {
	t.Helper()
	l, err := NewSharedLimiter(store, "test", cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func allowN(l *SharedLimiter, key string, n int) int {
	ok := 0
	for range n {
		if l.Allow(context.Background(), key) {
			ok++
		}
	}
	return ok
}

func TestSharedLimiterConfigValidate(t *testing.T) {
	if err := (SharedLimiterConfig{Limit: 1}).Validate(); err != nil {
		t.Fatal(err)
	}
	err := SharedLimiterConfig{Limit: 0, Window: -1, Batch: -1, Failure: 7, StoreTimeout: -1, MaxKeys: -1}.Validate()
	for _, want := range []string{"limit", "window", "batch", "store failure", "store timeout", "max keys"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Validate() = %v, want it to mention %s", err, want)
		}
	}
	if err := (SharedLimiterConfig{Limit: 1, Window: time.Microsecond}).Validate(); err == nil {
		t.Error("a window under 1ms was accepted")
	}
	if _, err := NewSharedLimiter(nil, "", SharedLimiterConfig{Limit: 1}); err == nil ||
		!strings.Contains(err.Error(), "store is required") || !strings.Contains(err.Error(), "name is required") {
		t.Errorf("NewSharedLimiter(nil, \"\") = %v", err)
	}
}

func TestSharedLimiterHoldsAcrossProcesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryCounterStore()
		cfg := SharedLimiterConfig{Limit: 10, Window: time.Minute}
		a, b := mustShared(t, store, cfg), mustShared(t, store, cfg)
		got := allowN(a, "alice", 6) + allowN(b, "alice", 6) + allowN(a, "alice", 3)
		if got != 10 {
			t.Fatalf("two processes admitted %d calls, want 10", got)
		}
		if allowN(b, "bob", 10) != 10 {
			t.Fatal("alice used up bob's limit")
		}
	})
}

func TestSharedLimiterSlidingWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryCounterStore()
		l := mustShared(t, store, SharedLimiterConfig{Limit: 10, Window: time.Minute})
		if allowN(l, "k", 10) != 10 {
			t.Fatal("the first window was not admitted in full")
		}
		time.Sleep(time.Minute) // the start of the next window: the previous one weighs fully
		if l.Allow(t.Context(), "k") {
			t.Fatal("a call right after a full window was admitted")
		}
		time.Sleep(30 * time.Second) // halfway: the previous window weighs 5
		if got := allowN(l, "k", 10); got != 5 {
			t.Fatalf("halfway through the next window %d calls were admitted, want 5", got)
		}
		// A fresh process knows nothing of the previous window but reads it.
		other := mustShared(t, store, SharedLimiterConfig{Limit: 10, Window: time.Minute})
		if other.Allow(t.Context(), "k") {
			t.Fatal("a second process went past the limit")
		}
		time.Sleep(2 * time.Minute) // both windows have passed
		if got := allowN(other, "k", 11); got != 10 {
			t.Fatalf("after a quiet period %d calls were admitted, want 10", got)
		}
	})
}

func TestSharedLimiterBookedCallFitsLater(t *testing.T) {
	for _, batch := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			store := newCountingStore()
			l := mustShared(t, store, SharedLimiterConfig{Limit: 4, Window: time.Minute, Batch: batch})
			allowN(l, "k", 4)
			time.Sleep(time.Minute + 15*time.Second) // the previous window weighs 3
			if !l.Allow(t.Context(), "k") {
				t.Fatal("position 1 did not fit")
			}
			adds := store.adds.Load()
			if l.Allow(t.Context(), "k") || l.Allow(t.Context(), "k") || store.adds.Load() != adds {
				t.Fatalf("batch %d: position 2 fit, or went to the store, while the previous window weighs 3", batch)
			}
			time.Sleep(15 * time.Second) // the previous window weighs 2
			if !l.Allow(t.Context(), "k") {
				t.Fatalf("batch %d: position 2 did not fit once the previous window weighed less", batch)
			}
			if want := adds + int64(2-batch); store.adds.Load() != want {
				t.Fatalf("batch %d: %d adds, want %d", batch, store.adds.Load(), want)
			}
		})
	}
}

func TestSharedLimiterRejectsLocallyOverLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		l := mustShared(t, store, SharedLimiterConfig{Limit: 3, Window: time.Minute})
		allowN(l, "k", 4)
		adds := store.adds.Load()
		if allowN(l, "k", 100) != 0 || store.adds.Load() != adds {
			t.Fatalf("calls over the limit went to the store: %d adds", store.adds.Load()-adds)
		}
	})
}

func TestSharedLimiterBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		cfg := SharedLimiterConfig{Limit: 10, Window: time.Minute, Batch: 4}
		a, b := mustShared(t, store, cfg), mustShared(t, store, cfg)
		if allowN(a, "k", 4) != 4 || store.adds.Load() != 1 {
			t.Fatalf("a batch of 4 took %d adds", store.adds.Load())
		}
		if !a.Allow(t.Context(), "k") || !b.Allow(t.Context(), "k") {
			t.Fatal("a call within the limit was rejected")
		}
		// a holds positions 6-8, b holds 9-10 (its batch capped at the limit).
		if got := allowN(b, "k", 5); got != 1 {
			t.Fatalf("b admitted %d more calls, want 1", got)
		}
		if got := allowN(a, "k", 5); got != 3 {
			t.Fatalf("a admitted %d more calls, want 3", got)
		}
		if _, err := NewSharedLimiter(store, "x", SharedLimiterConfig{Limit: 2, Batch: 10}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSharedLimiterBatchUsesBookedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := NewMemoryCounterStore()
		store.Add(t.Context(), counterKey(storeKey("test", "k"), time.Now().UnixNano()/int64(time.Minute)), 8, time.Hour)
		l := mustShared(t, store, SharedLimiterConfig{Limit: 10, Window: time.Minute, Batch: 5})
		if got := allowN(l, "k", 5); got != 2 {
			t.Fatalf("a batch that crosses the limit admitted %d calls, want 2", got)
		}
	})
}

func TestSharedLimiterFailurePolicies(t *testing.T) {
	down := errors.New("store down")
	t.Run("open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newCountingStore()
			store.fail(down)
			var reported atomic.Int64
			l := mustShared(t, store, SharedLimiterConfig{Limit: 1, Failure: FailOpen, OnStoreError: func(err error) {
				if errors.Is(err, down) {
					reported.Add(1)
				}
			}})
			if allowN(l, "k", 5) != 5 {
				t.Fatal("FailOpen rejected a call")
			}
			if reported.Load() != storeFailures {
				t.Fatalf("OnStoreError was called %d times, want %d", reported.Load(), storeFailures)
			}
		})
	})
	t.Run("closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newCountingStore()
			store.fail(down)
			l := mustShared(t, store, SharedLimiterConfig{Limit: 1, Failure: FailClosed})
			err := l.Do(t.Context(), "k", func(context.Context) error { t.Fatal("op ran"); return nil })
			if !errors.Is(err, ErrRejected) || !errors.Is(err, down) || errors.Is(err, ErrLimited) {
				t.Fatalf("FailClosed returned %v", err)
			}
			if !strings.Contains(err.Error(), "store down") {
				t.Fatalf("error %q hides the cause", err)
			}
		})
	})
	t.Run("local", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newCountingStore()
			store.fail(down)
			l := mustShared(t, store, SharedLimiterConfig{Limit: 3})
			if got := allowN(l, "k", 10); got != 3 {
				t.Fatalf("FailLocal admitted %d calls, want 3", got)
			}
			// The breaker skips the store after three failures.
			if store.adds.Load() != storeFailures {
				t.Fatalf("the store was called %d times while down, want %d", store.adds.Load(), storeFailures)
			}
			store.heal()
			time.Sleep(time.Minute)
			if got := allowN(l, "k", 10); got != 3 {
				t.Fatalf("after recovery %d calls were admitted, want 3", got)
			}
		})
	})
}

func TestSharedLimiterPreviousWindowUnreadable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		l := mustShared(t, store, SharedLimiterConfig{Limit: 2, Window: time.Minute})
		allowN(l, "k", 2)
		time.Sleep(time.Minute)
		err := errors.New("load failed")
		store.failLoad.Store(&err)
		if !l.Allow(t.Context(), "k") {
			t.Fatal("with the previous window unreadable, the current one did not count alone")
		}
		store.failLoad.Store(nil)
		loads := store.loads.Load()
		if l.Allow(t.Context(), "k") || store.loads.Load() != loads+1 {
			t.Fatal("the previous window was not read again")
		}
	})
}

func TestSharedLimiterStoreTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		store.block = make(chan struct{})
		l := mustShared(t, store, SharedLimiterConfig{Limit: 1, Failure: FailOpen, StoreTimeout: 50 * time.Millisecond})
		start := time.Now()
		if !l.Allow(t.Context(), "k") {
			t.Fatal("a store that timed out did not fail open")
		}
		if d := time.Since(start); d != 50*time.Millisecond {
			t.Fatalf("the call took %s, want the store timeout", d)
		}
	})
}

func TestSharedLimiterContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		l := mustShared(t, store, SharedLimiterConfig{Limit: 1, Failure: FailOpen, StoreTimeout: time.Hour})
		cause := errors.New("client left")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := l.Do(ctx, "k", func(context.Context) error { return nil }); !errors.Is(err, cause) {
			t.Fatalf("Do with an ended context = %v", err)
		}
		if l.Allow(ctx, "k") {
			t.Fatal("Allow with an ended context reported true")
		}

		// A call that ends while the store is slow returns its cause, not
		// the failure policy.
		store.block = make(chan struct{})
		ctx, cancel = context.WithCancelCause(t.Context())
		var wg sync.WaitGroup
		var first, second error
		wg.Go(func() { first = l.Do(ctx, "k", func(context.Context) error { return nil }) })
		synctest.Wait()
		wg.Go(func() { second = l.Do(ctx, "k", func(context.Context) error { return nil }) }) // waits for the key's lock
		synctest.Wait()
		cancel(cause)
		wg.Wait()
		if !errors.Is(first, cause) || !errors.Is(second, cause) {
			t.Fatalf("calls cancelled while waiting returned %v and %v", first, second)
		}
	})
}

func TestSharedLimiterGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustShared(t, NewMemoryCounterStore(), SharedLimiterConfig{Limit: 1})
		v, err := l.Get(t.Context(), "k", func(context.Context) (int, error) { return 7, nil })
		if v != 7 || err != nil {
			t.Fatalf("Get = %d, %v", v, err)
		}
		v, err = l.Get(t.Context(), "k", func(context.Context) (int, error) { return 7, nil })
		if v != 0 || !errors.Is(err, ErrLimited) {
			t.Fatalf("Get over the limit = %d, %v", v, err)
		}
	})
}

func TestSharedLimiterLongKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustShared(t, NewMemoryCounterStore(), SharedLimiterConfig{Limit: 1})
		long := strings.Repeat("x", 1000)
		if !l.Allow(t.Context(), long) || l.Allow(t.Context(), long) {
			t.Fatal("a long key was not limited")
		}
		if !l.Allow(t.Context(), long+"y") {
			t.Fatal("two long keys shared a counter")
		}
		if k := storeKey("n", long); len(k) > 2+1+64 || !strings.HasPrefix(k, "n:#") {
			t.Fatalf("storeKey of a long key = %q", k)
		}
	})
}

func TestSharedLimiterEvicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newCountingStore()
		l := mustShared(t, store, SharedLimiterConfig{Limit: 1, Window: time.Minute, MaxKeys: 2})
		for _, k := range []string{"a", "b", "c"} {
			l.Allow(t.Context(), k)
		}
		if n := len(l.remote.entries); n != 2 {
			t.Fatalf("the limiter keeps %d entries, want 2", n)
		}
		time.Sleep(3 * time.Minute)
		l.Allow(t.Context(), "d")
		if n := len(l.remote.entries); n != 1 {
			t.Fatalf("entries of earlier windows were not forgotten: %d left", n)
		}
		// A forgotten key reads the store again and is still limited.
		allowN(l, "e", 1)
		allowN(l, "f", 1)
		if l.Allow(t.Context(), "d") {
			t.Fatal("a forgotten key went past its limit")
		}
	})
}

func TestSharedLimiterConcurrent(t *testing.T) {
	store := NewMemoryCounterStore()
	cfg := SharedLimiterConfig{Limit: 100, Window: time.Hour, Batch: 3}
	limiters := []*SharedLimiter{mustShared(t, store, cfg), mustShared(t, store, cfg), mustShared(t, store, cfg)}
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Go(func() {
			for range 20 {
				if limiters[i%3].Allow(context.Background(), "k") {
					admitted.Add(1)
				}
			}
		})
	}
	wg.Wait()
	// The test may straddle an hour boundary, which allows a second window.
	if n := admitted.Load(); n > 200 || n < 90 {
		t.Fatalf("%d calls were admitted, want about 100", n)
	}
}

func TestMemoryCounterStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMemoryCounterStore()
		ctx := t.Context()
		if n, _ := s.Add(ctx, "a", 2, time.Second); n != 2 {
			t.Fatalf("Add = %d", n)
		}
		if n, _ := s.Add(ctx, "a", 3, time.Second); n != 5 {
			t.Fatalf("Add = %d", n)
		}
		if n, _ := s.Load(ctx, "a"); n != 5 {
			t.Fatalf("Load = %d", n)
		}
		if n, _ := s.Load(ctx, "b"); n != 0 {
			t.Fatalf("Load of a missing counter = %d", n)
		}
		time.Sleep(time.Second)
		if n, _ := s.Load(ctx, "a"); n != 0 {
			t.Fatalf("Load of an expired counter = %d", n)
		}
		if n, _ := s.Add(ctx, "a", 1, time.Second); n != 1 {
			t.Fatalf("Add to an expired counter = %d", n)
		}
		s.Add(ctx, "b", 1, time.Millisecond)
		time.Sleep(2 * time.Second)
		s.Add(ctx, "c", 1, time.Second)
		if s.Len() != 1 {
			t.Fatalf("expired counters were not swept: %d left", s.Len())
		}
	})
}

func TestStoreFailureText(t *testing.T) {
	for _, f := range []StoreFailure{FailLocal, FailOpen, FailClosed} {
		text, err := f.MarshalText()
		if err != nil {
			t.Fatal(err)
		}
		var got StoreFailure = 9
		if err := got.UnmarshalText(text); err != nil || got != f {
			t.Fatalf("%s round-tripped to %s, %v", f, got, err)
		}
	}
	var f StoreFailure = 9
	if err := f.UnmarshalText(nil); err != nil || f != FailLocal {
		t.Fatalf("empty text = %s, %v", f, err)
	}
	if err := f.UnmarshalText([]byte("sometimes")); err == nil {
		t.Fatal("an unknown policy was accepted")
	}
	if _, err := StoreFailure(9).MarshalText(); err == nil {
		t.Fatal("an invalid policy was marshaled")
	}
	if s := StoreFailure(9).String(); s != "StoreFailure(9)" {
		t.Fatalf("String = %q", s)
	}
}

func TestStoreGuardTimeoutCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newStoreGuard(50*time.Millisecond, nil)
		err := g.do(t.Context(), func(ctx context.Context) error {
			<-ctx.Done()
			return context.Cause(ctx)
		})
		if !errors.Is(err, errStoreTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want the store timeout cause matching DeadlineExceeded", err)
		}
	})
}

// textStore refuses the keys that PostgreSQL refuses in text.
type textStore struct{ *MemoryCounterStore }

func (s textStore) Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	if !utf8.ValidString(key) || strings.Contains(key, "\x00") {
		return 0, errors.New("invalid byte sequence for encoding UTF8")
	}
	return s.MemoryCounterStore.Add(ctx, key, n, ttl)
}

// Keys that are not text must not trip the store's breaker, which would put
// every key under the Failure policy.
// A new key reads the window of the least recently used one, to make room,
// while a call of that key moves it to the next window.
func TestSharedLimiterEvictsWhileWindowsPass(t *testing.T) {
	for range 200 {
		l := mustShared(t, NewMemoryCounterStore(), SharedLimiterConfig{Limit: 10, Window: time.Millisecond})
		l.Allow(t.Context(), "old")
		time.Sleep(time.Millisecond)
		var wg sync.WaitGroup
		for _, key := range []string{"old", "new"} {
			wg.Go(func() { l.Allow(t.Context(), key) })
		}
		wg.Wait()
	}
}

func TestSharedLimiterKeysThatAreNotText(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustShared(t, textStore{NewMemoryCounterStore()}, SharedLimiterConfig{
			Limit: 1, Window: time.Hour, Failure: FailOpen,
			OnStoreError: func(err error) { t.Error(err) },
		})
		for _, key := range []string{"x\x00", "x\xff", "\x00", "x\x00y", "clean", digestKey("x\x00")} {
			if !l.Allow(t.Context(), key) || l.Allow(t.Context(), key) {
				t.Errorf("key %q was not limited on its own", key)
			}
		}
	})
}
