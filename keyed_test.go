package resil

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func mustKeyed(t testing.TB, cfg LimiterConfig, maxKeys int) *KeyedLimiter {
	t.Helper()
	k, err := NewKeyedLimiter(cfg, maxKeys)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestKeyedLimiterKeepsKeysApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1, Per: time.Minute, Burst: 2}, 10)
		for i := range 2 {
			if !k.Allow("a") {
				t.Fatalf("call %d of a's burst was rejected", i)
			}
		}
		if k.Allow("a") {
			t.Fatal("a went past its burst")
		}
		for i := range 2 {
			if !k.Allow("b") {
				t.Fatalf("call %d of b's burst was rejected: a used up b's bucket", i)
			}
		}
		time.Sleep(time.Minute)
		if !k.Allow("a") || k.Allow("a") {
			t.Fatal("a did not get exactly one token back after a minute")
		}
	})
}

func TestKeyedLimiterForgetsLeastRecentlyUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1, Per: time.Hour}, 2)
		k.Allow("a")
		k.Allow("b")
		k.Allow("a") // rejected, but a is now the most recent
		k.Allow("c") // forgets b, the least recently used
		if len(k.buckets) != 2 || k.recent.Len() != 2 {
			t.Fatalf("%d buckets, want 2", len(k.buckets))
		}
		if k.Allow("a") {
			t.Fatal("a, rejected but recent, was forgotten")
		}
		if !k.Allow("b") {
			t.Fatal("a forgotten key did not start with a full bucket")
		}
	})
}

func TestKeyedLimiterForgetsRefilledBuckets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1}, 100)
		for i := range 50 {
			k.Allow(fmt.Sprint(i))
		}
		time.Sleep(2 * time.Second)
		for i := range 25 {
			k.Allow(fmt.Sprint("new", i))
		}
		// Every new key drops up to two refilled buckets.
		if len(k.buckets) != 25 {
			t.Fatalf("%d buckets, want only the 25 active ones", len(k.buckets))
		}
	})
}

func TestKeyedLimiterDoWaitsAndRefunds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1, MaxWait: 2 * time.Second}, 10)
		start := time.Now()
		for range 2 {
			if err := k.Do(t.Context(), "a", func(context.Context) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if waited := time.Since(start); waited != time.Second {
			t.Fatalf("second call waited %v, want 1s", waited)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		time.AfterFunc(500*time.Millisecond, cancel)
		if err := k.Do(ctx, "a", func(context.Context) error { return nil }); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want the context's error", err)
		}
		// The abandoned call gave its token back: the next one is due 1s
		// after the last token taken, half a second from now.
		start = time.Now()
		got, err := k.Get(t.Context(), "a", func(context.Context) (int, error) { return 7, nil })
		if err != nil || got != 7 || time.Since(start) != 500*time.Millisecond {
			t.Fatalf("got %d %v after %v", got, err, time.Since(start))
		}
		for range 3 {
			k.reserve("b", time.Hour) // books three seconds ahead
		}
		if err := k.Do(t.Context(), "b", func(context.Context) error { return nil }); !errors.Is(err, ErrLimited) || !errors.Is(err, ErrRejected) {
			t.Fatalf("got %v, want ErrLimited beyond MaxWait", err)
		}
		cancel()
		if err := k.Do(ctx, "c", func(context.Context) error { t.Fatal("op ran on an ended context"); return nil }); err == nil {
			t.Fatal("an ended context was not reported")
		}
	})
}

func TestKeyedLimiterRefundAfterForget(t *testing.T) {
	k := mustKeyed(t, LimiterConfig{Rate: 1}, 1)
	k.refund("missing", booking{gen: 1}) // a forgotten bucket is full; nothing to return
	if len(k.buckets) != 0 {
		t.Fatal("refund created a bucket")
	}
}

// A call that gives up after its key's bucket was evicted and made again
// must not return its token to the new bucket, which never had it.
func TestKeyedLimiterRefundSkipsNewBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1, MaxWait: time.Hour}, 1)
		k.Allow("a")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error)
		go func() { done <- k.Do(ctx, "a", func(context.Context) error { return nil }) }()
		synctest.Wait() // waiting for a's next token
		k.Allow("b")    // evicts a, the only bucket
		k.Allow("a")    // a new bucket for a, its one token taken
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want the context's error", err)
		}
		if k.Allow("a") {
			t.Fatal("the abandoned call refunded a token to a bucket that never had it")
		}
	})
}

func TestKeyedLimiterLongKeys(t *testing.T) {
	k := mustKeyed(t, LimiterConfig{Rate: 1, Per: time.Hour}, 10)
	long := strings.Repeat("x", 1<<20)
	if !k.Allow(long+"a") || k.Allow(long+"a") {
		t.Fatal("a long key does not get its own bucket")
	}
	if !k.Allow(long + "b") {
		t.Fatal("long keys that differ only at the end share a bucket")
	}
	short := strings.Repeat("y", MaxKeyBytes)
	if !k.Allow(short) || k.Allow(short) {
		t.Fatal("a key of MaxKeyBytes does not get its own bucket")
	}
	for key := range k.buckets {
		if len(key) > len("#")+2*sha256.Size {
			t.Fatalf("stored a %d-byte key", len(key))
		}
	}
	// The digest of a long key names no bucket but its own.
	sum := sha256.Sum256([]byte(long + "a"))
	for _, digest := range []string{string(sum[:]), hex.EncodeToString(sum[:]), "#" + hex.EncodeToString(sum[:])} {
		if !k.Allow(digest) {
			t.Fatalf("%q shares the bucket of the key it is the digest of", digest)
		}
	}
	if _, ok := k.buckets[short]; !ok {
		t.Fatal("a key of MaxKeyBytes was not stored as it is")
	}
}

func TestKeyedLimiterRejectsWaitPastDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		k := mustKeyed(t, LimiterConfig{Rate: 1, MaxWait: time.Minute}, 10)
		k.Allow("a")
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		if err := k.Do(ctx, "a", func(context.Context) error { t.Error("op ran"); return nil }); !errors.Is(err, ErrLimited) {
			t.Fatalf("Do = %v, want ErrLimited at once", err)
		}
		time.Sleep(time.Second)
		if !k.Allow("a") {
			t.Fatal("no token at 1s: the call that could not wait kept a reservation")
		}
	})
}

func TestKeyedLimiterConfigValidation(t *testing.T) {
	if _, err := NewKeyedLimiter(LimiterConfig{Rate: 0}, 1); err == nil {
		t.Error("accepted a zero rate")
	}
	if _, err := NewKeyedLimiter(LimiterConfig{Rate: 1}, 0); err == nil {
		t.Error("accepted zero max keys")
	}
}

func TestKeyedLimiterConcurrentUse(t *testing.T) {
	k := mustKeyed(t, LimiterConfig{Rate: 1, Per: time.Hour, Burst: 10}, 64)
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := map[string]int{}
	for g := range 8 {
		wg.Go(func() {
			for i := range 100 {
				key := fmt.Sprint((g + i) % 4)
				if k.Allow(key) {
					mu.Lock()
					allowed[key]++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	for key, n := range allowed {
		if n != 10 {
			t.Errorf("key %s allowed %d calls, want its burst of 10", key, n)
		}
	}
}

func BenchmarkKeyedLimiterAllow(b *testing.B) {
	k := mustKeyed(b, LimiterConfig{Rate: 1e9}, 1024)
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprint("client-", i)
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		k.Allow(keys[i%len(keys)])
		i++
	}
}
