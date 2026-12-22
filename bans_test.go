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
)

// flakyBanStore wraps a MemoryBanStore and can fail its calls or make
// writes conflict.
type flakyBanStore struct {
	*MemoryBanStore
	loads     atomic.Int64
	fail      atomic.Pointer[error]
	conflicts atomic.Int64
}

func newFlakyBanStore() *flakyBanStore { return &flakyBanStore{MemoryBanStore: NewMemoryBanStore()} }

func (s *flakyBanStore) err() error {
	if err := s.fail.Load(); err != nil {
		return *err
	}
	return nil
}

func (s *flakyBanStore) Load(ctx context.Context, key string) (BanRecord, uint64, error) {
	s.loads.Add(1)
	if err := s.err(); err != nil {
		return BanRecord{}, 0, err
	}
	return s.MemoryBanStore.Load(ctx, key)
}

func (s *flakyBanStore) Store(ctx context.Context, key string, rec BanRecord, rev uint64, ttl time.Duration) (uint64, error) {
	if err := s.err(); err != nil {
		return 0, err
	}
	if s.conflicts.Add(-1) >= 0 {
		return 0, ErrStoreConflict
	}
	return s.MemoryBanStore.Store(ctx, key, rec, rev, ttl)
}

func (s *flakyBanStore) Delete(ctx context.Context, key string) (uint64, error) {
	if err := s.err(); err != nil {
		return 0, err
	}
	return s.MemoryBanStore.Delete(ctx, key)
}

// plainBanStore hides the Watch method of a store.
type plainBanStore struct{ BanStore }

func mustBans(t testing.TB, store BanStore, cfg BanConfig) *Bans {
	t.Helper()
	b, err := NewBans(store, "test", cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func violate(t testing.TB, b *Bans, key string, n int) time.Duration {
	t.Helper()
	var d time.Duration
	for range n {
		var err error
		if d, err = b.Violation(context.Background(), key); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

func TestBanConfigValidate(t *testing.T) {
	if err := (BanConfig{}).Validate(); err != nil {
		t.Fatal(err)
	}
	err := BanConfig{Threshold: -1, Window: -1, Ladder: []time.Duration{time.Minute, 0}, Forgive: -1, Failure: -1,
		StoreTimeout: -1, CacheTTL: -1, MaxKeys: -1}.Validate()
	for _, want := range []string{"threshold", "window", "ladder[1]", "forgive", "store failure", "store timeout", "cache ttl", "max keys"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("Validate() = %v, want it to mention %s", err, want)
		}
	}
	if _, err := NewBans(nil, "", BanConfig{}); err == nil ||
		!strings.Contains(err.Error(), "store is required") || !strings.Contains(err.Error(), "name is required") {
		t.Errorf("NewBans(nil, \"\") = %v", err)
	}
}

func TestBansLadder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var bans []time.Duration
		b := mustBans(t, NewMemoryBanStore(), BanConfig{Threshold: 3, CacheTTL: time.Nanosecond, OnBan: func(key string, d time.Duration) {
			if key != "mallory" {
				t.Errorf("OnBan key = %q", key)
			}
			bans = append(bans, d)
		}})
		ctx := t.Context()
		for i, want := range []time.Duration{time.Minute, 30 * time.Minute, time.Hour, time.Hour} {
			if d := violate(t, b, "mallory", 2); d != 0 {
				t.Fatalf("ban %d started after two violations: %s", i, d)
			}
			if d := violate(t, b, "mallory", 1); d != want {
				t.Fatalf("ban %d lasts %s, want %s", i, d, want)
			}
			if d, ok := b.Banned(ctx, "mallory"); !ok || d != want {
				t.Fatalf("Banned = %s, %t", d, ok)
			}
			if err := b.Do(ctx, "mallory", func(context.Context) error { return nil }); !errors.Is(err, ErrBanned) || !errors.Is(err, ErrRejected) {
				t.Fatalf("Do while banned = %v", err)
			}
			if d := violate(t, b, "mallory", 5); d != want {
				t.Fatalf("a violation while banned changed the ban to %s", d)
			}
			time.Sleep(want)
			if _, ok := b.Banned(ctx, "mallory"); ok {
				t.Fatalf("ban %d did not end", i)
			}
		}
		if len(bans) != 4 {
			t.Fatalf("OnBan was called %d times, want 4", len(bans))
		}
		if _, ok := b.Banned(ctx, "alice"); ok {
			t.Fatal("alice is banned")
		}
	})
}

func TestBansWindowAndForgiveness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBans(t, NewMemoryBanStore(), BanConfig{Threshold: 2, Window: time.Minute, Forgive: time.Hour, CacheTTL: time.Nanosecond})
		violate(t, b, "k", 1)
		time.Sleep(time.Minute)
		if d := violate(t, b, "k", 1); d != 0 {
			t.Fatal("violations a window apart started a ban")
		}
		if d := violate(t, b, "k", 1); d != time.Minute {
			t.Fatalf("first ban = %s", d)
		}
		time.Sleep(time.Minute + 59*time.Minute) // not quite forgiven
		if d := violate(t, b, "k", 2); d != 30*time.Minute {
			t.Fatalf("second ban = %s, want 30m", d)
		}
		time.Sleep(30*time.Minute + 2*time.Hour) // both steps forgiven
		if d := violate(t, b, "k", 2); d != time.Minute {
			t.Fatalf("ban after forgiveness = %s, want 1m", d)
		}
	})
}

func TestBansBanAndUnban(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBans(t, NewMemoryBanStore(), BanConfig{Ladder: []time.Duration{time.Hour, 2 * time.Hour}})
		ctx := t.Context()
		if d, err := b.Ban(ctx, "k"); d != time.Hour || err != nil {
			t.Fatalf("Ban = %s, %v", d, err)
		}
		time.Sleep(time.Minute)
		if d, err := b.Ban(ctx, "k"); d != 59*time.Minute || err != nil {
			t.Fatalf("Ban while banned = %s, %v", d, err)
		}
		if err := b.Unban(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if _, ok := b.Banned(ctx, "k"); ok {
			t.Fatal("the key is banned after Unban")
		}
		if d, _ := b.Ban(ctx, "k"); d != time.Hour {
			t.Fatalf("Unban did not reset the ladder: next ban %s", d)
		}
		if err := b.Unban(ctx, "nobody"); err != nil {
			t.Fatal(err)
		}
		v, err := b.Get(ctx, "other", func(context.Context) (int, error) { return 3, nil })
		if v != 3 || err != nil {
			t.Fatalf("Get = %d, %v", v, err)
		}
	})
}

func TestBansAcrossProcessesWithCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFlakyBanStore()
		a := mustBans(t, store, BanConfig{Threshold: 1})
		b := mustBans(t, store, BanConfig{Threshold: 1, CacheTTL: 5 * time.Second})
		ctx := t.Context()
		if _, ok := b.Banned(ctx, "k"); ok {
			t.Fatal("banned before any violation")
		}
		violate(t, a, "k", 1)
		loads := store.loads.Load()
		if _, ok := b.Banned(ctx, "k"); ok || store.loads.Load() != loads {
			t.Fatal("Banned did not answer from its cache")
		}
		time.Sleep(5 * time.Second)
		if d, ok := b.Banned(ctx, "k"); !ok || d != 55*time.Second {
			t.Fatalf("a ban from another process was not seen after CacheTTL: %s, %t", d, ok)
		}
		if err := a.Unban(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if _, ok := b.Banned(ctx, "k"); !ok {
			t.Fatal("the cached ban did not hold within CacheTTL")
		}
		time.Sleep(5 * time.Second)
		if _, ok := b.Banned(ctx, "k"); ok {
			t.Fatal("an Unban from another process was not seen after CacheTTL")
		}
	})
}

func TestBansWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFlakyBanStore()
		a := mustBans(t, store, BanConfig{Threshold: 1})
		b := mustBans(t, store, BanConfig{Threshold: 1, CacheTTL: time.Hour})
		other, _ := NewBans(store, "other", BanConfig{Threshold: 1})
		ctx := t.Context()
		violate(t, a, "early", 1)
		b.Banned(ctx, "k") // cached as not banned for an hour

		watchCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- b.Watch(watchCtx) }()
		synctest.Wait()
		if err := b.Watch(ctx); err == nil {
			t.Fatal("a second Watch was accepted")
		}
		banned := func(key string) bool {
			t.Helper()
			loads := store.loads.Load()
			_, ok := b.Banned(ctx, key)
			if store.loads.Load() != loads {
				t.Fatal("Banned went to the store while watching")
			}
			return ok
		}
		if !banned("early") {
			t.Fatal("a ban from before Watch was not loaded")
		}
		violate(t, a, "k", 1)
		violate(t, other, "k", 1)
		if !banned("k") {
			t.Fatal("a ban from another process was not seen at once while watching")
		}
		if err := a.Unban(ctx, "k"); err != nil {
			t.Fatal(err)
		}
		if banned("k") {
			t.Fatal("an Unban from another process was not seen at once while watching")
		}
		if n := len(b.replica); n != 1 {
			t.Fatalf("the replica holds %d bans, want 1 (bans of other names are skipped)", n)
		}
		// Writes from this process reach the replica at once, and older
		// changes do not undo them.
		if d, _ := b.Ban(ctx, "mine"); d != time.Minute {
			t.Fatalf("Ban = %s", d)
		}
		b.mu.Lock()
		b.applyReplica(storeKey("test", "mine"), time.Time{}, 1, time.Now())
		b.mu.Unlock()
		if _, ok := b.Banned(ctx, "mine"); !ok {
			t.Fatal("an older change undid a newer ban")
		}
		time.Sleep(2 * time.Minute) // bans end, and the replica is swept
		violate(t, a, "late", 1)
		if n := len(b.replica); n != 1 {
			t.Fatalf("the replica holds %d bans after a sweep, want 1", n)
		}

		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("Watch = %v", err)
		}
		if b.replica != nil || b.synced {
			t.Fatal("the replica was kept after Watch returned")
		}
		if err := mustBans(t, plainBanStore{store}, BanConfig{}).Watch(ctx); err == nil {
			t.Fatal("Watch on a store that cannot watch did not fail")
		}
	})
}

func TestBansConflicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := newFlakyBanStore()
		b := mustBans(t, store, BanConfig{Threshold: 1})
		store.conflicts.Store(3)
		if d, err := b.Violation(t.Context(), "k"); d != time.Minute || err != nil {
			t.Fatalf("Violation after conflicts = %s, %v", d, err)
		}
		store.conflicts.Store(maxUpdates)
		if _, err := b.Ban(t.Context(), "j"); !errors.Is(err, ErrStoreConflict) {
			t.Fatalf("Ban that kept conflicting = %v", err)
		}
	})
}

func TestBansConcurrentViolations(t *testing.T) {
	store := NewMemoryBanStore()
	cfg := BanConfig{Threshold: 50, CacheTTL: time.Nanosecond}
	procs := []*Bans{mustBans(t, store, cfg), mustBans(t, store, cfg)}
	var banned atomic.Int64
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			for range 5 {
				d, err := procs[i%2].Violation(context.Background(), "k")
				if err != nil {
					t.Error(err)
				}
				if d > 0 {
					banned.Add(1)
				}
			}
		})
	}
	wg.Wait()
	if _, ok := procs[0].Banned(context.Background(), "k"); !ok || banned.Load() == 0 {
		t.Fatalf("50 concurrent violations did not reach the threshold of 50: %d banned", banned.Load())
	}
}

func TestBansFailurePolicies(t *testing.T) {
	down := errors.New("store down")
	t.Run("local", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newFlakyBanStore()
			var reported atomic.Int64
			b := mustBans(t, store, BanConfig{Threshold: 2, OnStoreError: func(error) { reported.Add(1) }})
			ctx := t.Context()
			violate(t, b, "known", 2)
			store.fail.Store(&down)
			if d := violate(t, b, "k", 2); d != time.Minute {
				t.Fatalf("FailLocal ban = %s", d)
			}
			if _, ok := b.Banned(ctx, "k"); !ok {
				t.Fatal("a ban recorded in the process does not hold")
			}
			if _, ok := b.Banned(ctx, "known"); !ok {
				t.Fatal("a known ban did not hold while the store is down")
			}
			if _, ok := b.Banned(ctx, "other"); ok {
				t.Fatal("FailLocal reported an unknown key as banned")
			}
			if err := b.Unban(ctx, "k"); err == nil {
				t.Fatalf("Unban while down = %v", err)
			}
			if _, ok := b.Banned(ctx, "k"); ok {
				t.Fatal("Unban did not lift a ban recorded in the process")
			}
			if reported.Load() == 0 {
				t.Fatal("OnStoreError was not called")
			}
		})
	})
	t.Run("open", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newFlakyBanStore()
			store.fail.Store(&down)
			b := mustBans(t, store, BanConfig{Failure: FailOpen})
			if _, err := b.Violation(t.Context(), "k"); !errors.Is(err, down) {
				t.Fatalf("Violation while down = %v", err)
			}
			if _, ok := b.Banned(t.Context(), "k"); ok {
				t.Fatal("FailOpen reported a key as banned")
			}
		})
	})
	t.Run("closed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := newFlakyBanStore()
			store.fail.Store(&down)
			b := mustBans(t, store, BanConfig{Failure: FailClosed})
			if d, ok := b.Banned(t.Context(), "k"); !ok || d != 0 {
				t.Fatalf("FailClosed Banned = %s, %t", d, ok)
			}
			if err := b.Do(t.Context(), "k", func(context.Context) error { return nil }); !errors.Is(err, ErrBanned) {
				t.Fatalf("FailClosed Do = %v", err)
			}
		})
	})
}

func TestBansContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBans(t, NewMemoryBanStore(), BanConfig{})
		cause := errors.New("gone")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(cause)
		if err := b.Do(ctx, "k", func(context.Context) error { return nil }); !errors.Is(err, cause) {
			t.Fatalf("Do = %v", err)
		}
		if _, err := b.Violation(ctx, "k"); !errors.Is(err, cause) {
			t.Fatalf("Violation = %v", err)
		}
	})
}

func TestBansCacheBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := mustBans(t, NewMemoryBanStore(), BanConfig{MaxKeys: 10, CacheTTL: time.Hour})
		for i := range 25 {
			b.Banned(t.Context(), string(rune('a'+i)))
		}
		if n := len(b.cache); n > 10 {
			t.Fatalf("the cache holds %d keys, want at most 10", n)
		}
	})
}

func TestBansTTL(t *testing.T) {
	b := mustBans(t, NewMemoryBanStore(), BanConfig{Window: time.Minute, Forgive: time.Hour})
	now := time.Now()
	if d := b.ttl(BanRecord{Violations: []time.Time{now}}, now); d != time.Minute {
		t.Fatalf("ttl of a violation = %s", d)
	}
	if d := b.ttl(BanRecord{Level: 2, Until: now.Add(time.Minute)}, now); d != 2*time.Hour+time.Minute {
		t.Fatalf("ttl of a ban = %s", d)
	}
	if d := b.ttl(BanRecord{}, now); d != time.Second {
		t.Fatalf("ttl of an empty record = %s", d)
	}
}

func TestMemoryBanStore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewMemoryBanStore()
		ctx := t.Context()
		rev, err := s.Store(ctx, "k", BanRecord{Level: 1}, 0, time.Minute)
		if err != nil || rev != 1 {
			t.Fatalf("Store = %d, %v", rev, err)
		}
		if _, err := s.Store(ctx, "k", BanRecord{}, 0, time.Minute); !errors.Is(err, ErrStoreConflict) {
			t.Fatalf("Store at a stale revision = %v", err)
		}
		time.Sleep(time.Minute)
		if rec, rev, _ := s.Load(ctx, "k"); rev != 0 || rec.Level != 0 {
			t.Fatalf("an expired record was loaded: %+v, %d", rec, rev)
		}
	})
}

// OnBan gets the caller's key, not the form the store keeps.
func TestBansOnBanKey(t *testing.T) {
	for _, failing := range []bool{false, true} {
		for _, key := range []string{"u-1", strings.Repeat("u", MaxKeyBytes+1), "u\x00", "u\xff"} {
			var got string
			var store BanStore = NewMemoryBanStore()
			if failing {
				store = brokenBanStore{store}
			}
			b, err := NewBans(store, "send", BanConfig{Threshold: 1, OnBan: func(key string, _ time.Duration) { got = key }})
			if err != nil {
				t.Fatal(err)
			}
			if d, err := b.Violation(t.Context(), key); err != nil || d == 0 || got != key {
				t.Errorf("OnBan got %q for %q: %s, %v", got, key, d, err)
			}
			if _, banned := b.Banned(t.Context(), key); !banned {
				t.Errorf("%q is not banned", key)
			}
		}
	}
}

// brokenBanStore fails every read, so that Bans records in the process.
type brokenBanStore struct{ BanStore }

func (brokenBanStore) Load(context.Context, string) (BanRecord, uint64, error) {
	return BanRecord{}, 0, errors.New("down")
}
