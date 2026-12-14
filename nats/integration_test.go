//go:build integration

package nats_test

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/resil/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func connect(t *testing.T) jetstream.JetStream {
	t.Helper()
	conn, err := natsgo.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestIntegrationCounterStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	js := connect(t)
	stream := "resil_it_" + rand.Text()[:8]
	s, err := nats.NewCounterStore(ctx, nats.CounterConfig{JetStream: js, Stream: stream, MaxWindow: time.Second, Memory: true})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), stream)

	// Concurrent adds from many goroutines are exact.
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 10 {
				if _, err := s.Add(ctx, "send:alice@1", 1, 2*time.Second); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if n, err := s.Load(ctx, "send:alice@1"); n != 200 || err != nil {
		t.Fatalf("Load after 200 concurrent adds = %d, %v", n, err)
	}
	if n, err := s.Add(ctx, "send:alice@1", 5, 2*time.Second); n != 205 || err != nil {
		t.Fatalf("Add = %d, %v", n, err)
	}
	if n, err := s.Load(ctx, "missing"); n != 0 || err != nil {
		t.Fatalf("Load of a missing counter = %d, %v", n, err)
	}
	if _, err := s.Add(ctx, "k", 1, time.Minute); err == nil {
		t.Fatal("Add with a ttl beyond MaxWindow succeeded")
	}
	info, err := js.Stream(ctx, stream)
	if err != nil {
		t.Fatal(err)
	}
	if st, _ := info.Info(ctx); st.State.Msgs != 1 {
		t.Fatalf("the stream keeps %d messages for one counter, want 1", st.State.Msgs)
	}
	// The stream's age limit drops old counters.
	eventually(t, 15*time.Second, "an old counter was not dropped", func() bool {
		n, err := s.Load(ctx, "send:alice@1")
		return err == nil && n == 0
	})
}

func TestIntegrationSharedLimiter(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	js := connect(t)
	stream := "resil_it_" + rand.Text()[:8]
	s, err := nats.NewCounterStore(ctx, nats.CounterConfig{JetStream: js, Stream: stream, MaxWindow: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), stream)

	for _, batch := range []int{1, 4} {
		cfg := resil.SharedLimiterConfig{Limit: 50, Window: time.Hour, Batch: batch, Failure: resil.FailClosed, StoreTimeout: 2 * time.Second}
		var limiters []*resil.SharedLimiter
		for range 3 {
			l, err := resil.NewSharedLimiter(s, "send", cfg)
			if err != nil {
				t.Fatal(err)
			}
			limiters = append(limiters, l)
		}
		key := "alice-" + rand.Text()[:6]
		var admitted, failed atomic.Int64
		var wg sync.WaitGroup
		for i := range 30 {
			wg.Go(func() {
				for range 5 {
					err := limiters[i%3].Do(ctx, key, func(context.Context) error { return nil })
					switch {
					case err == nil:
						admitted.Add(1)
					case !errors.Is(err, resil.ErrLimited):
						failed.Add(1)
						t.Error(err)
					}
				}
			})
		}
		wg.Wait()
		// An hour boundary during the run would allow a second window.
		if n := admitted.Load(); n > 50 && time.Now().Minute() != 0 {
			t.Fatalf("batch %d: %d calls were admitted across three processes, limit 50", batch, n)
		}
		if n := admitted.Load(); batch == 1 && n != 50 {
			t.Fatalf("batch 1: %d calls were admitted, want exactly 50", n)
		}
		if n := admitted.Load(); n < int64(50-3*(batch-1)) {
			t.Fatalf("batch %d: only %d calls were admitted", batch, n)
		}
	}
}

func TestIntegrationBans(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	js := connect(t)
	bucket := "resil_it_" + rand.Text()[:8]
	s, err := nats.NewBanStore(ctx, nats.BanConfig{JetStream: js, Bucket: bucket, MarkerTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), bucket)

	// Compare-and-set and per-key TTL.
	rev, err := s.Store(ctx, "x:k", resil.BanRecord{Level: 1}, 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store(ctx, "x:k", resil.BanRecord{}, 0, time.Second); !errors.Is(err, resil.ErrStoreConflict) {
		t.Fatalf("a second create = %v", err)
	}
	if _, err := s.Store(ctx, "x:k", resil.BanRecord{}, rev+100, time.Second); !errors.Is(err, resil.ErrStoreConflict) {
		t.Fatalf("Store at a wrong revision = %v", err)
	}
	if _, err := s.Store(ctx, "x:k", resil.BanRecord{Level: 2}, rev, time.Second); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "a record did not lapse after its TTL", func() bool {
		_, rev, err := s.Load(ctx, "x:k")
		return err == nil && rev == 0
	})
	if _, err := s.Store(ctx, "x:k", resil.BanRecord{Level: 3}, 0, time.Minute); err != nil {
		t.Fatalf("create after a lapse = %v", err)
	}

	var onBan atomic.Int64
	a, _ := resil.NewBans(s, "chat", resil.BanConfig{Threshold: 3, OnBan: func(string, time.Duration) { onBan.Add(1) }})
	b, _ := resil.NewBans(s, "chat", resil.BanConfig{Threshold: 3, CacheTTL: time.Hour})
	go b.Watch(ctx)
	b.Banned(ctx, "mallory")

	// Violations from many goroutines in two processes add up.
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if _, err := a.Violation(ctx, "mallory"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if onBan.Load() != 1 {
		t.Fatalf("OnBan was called %d times, want 1", onBan.Load())
	}
	eventually(t, 5*time.Second, "a ban was not seen through the watch", func() bool {
		d, ok := b.Banned(ctx, "mallory")
		return ok && d > 50*time.Second
	})
	if err := a.Unban(ctx, "mallory"); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "an Unban was not seen through the watch", func() bool {
		_, ok := b.Banned(ctx, "mallory")
		return !ok
	})
	if d, err := a.Ban(ctx, "mallory"); d != time.Minute || err != nil {
		t.Fatalf("Ban after Unban = %s, %v", d, err)
	}
}
