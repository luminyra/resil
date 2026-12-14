//go:build integration

package redis_test

import (
	"crypto/rand"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/resil/redis"
	goredis "github.com/redis/go-redis/v9"
)

func connect(t *testing.T) *goredis.Client {
	t.Helper()
	options, err := goredis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	client := goredis.NewClient(options)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestIntegrationCounterStore(t *testing.T) {
	ctx := t.Context()
	client := connect(t)
	prefix := "it:" + rand.Text()[:8] + ":"
	s, err := redis.NewCounterStore(redis.CounterConfig{Client: client, Prefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Load(ctx, "a"); n != 0 || err != nil {
		t.Fatalf("a counter that is not: %d, %v", n, err)
	}

	// Concurrent adds are exact.
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			for range 10 {
				if _, err := s.Add(ctx, "a", 1, time.Minute); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if n, err := s.Add(ctx, "a", 5, time.Hour); n != 205 || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}
	if n, err := s.Load(ctx, "a"); n != 205 || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}
	// The expiry is that of the first add.
	if ttl := client.PTTL(ctx, prefix+"a").Val(); ttl <= 0 || ttl > time.Minute {
		t.Fatalf("expires in %s", ttl)
	}

	// A counter is gone after its ttl, and starts again.
	if _, err := s.Add(ctx, "b", 3, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	if n, err := s.Load(ctx, "b"); n != 0 || err != nil {
		t.Fatalf("an expired counter: %d, %v", n, err)
	}
	if n, err := s.Add(ctx, "b", 1, time.Minute); n != 1 || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}

	// A value that is no counter is an error, not zero.
	client.Set(ctx, prefix+"c", "text", time.Minute)
	if _, err := s.Load(ctx, "c"); err == nil || !strings.Contains(err.Error(), "load counter") {
		t.Fatalf("got %v", err)
	}
	if _, err := s.Add(ctx, "c", 1, time.Minute); err == nil {
		t.Fatal("added to text")
	}
}

// Two limiters on one store share the limit.
func TestIntegrationSharedLimiter(t *testing.T) {
	s, err := redis.NewCounterStore(redis.CounterConfig{Client: connect(t), Prefix: "it:" + rand.Text()[:8] + ":"})
	if err != nil {
		t.Fatal(err)
	}
	newLimiter := func() *resil.SharedLimiter {
		l, err := resil.NewSharedLimiter(s, "it", resil.SharedLimiterConfig{Limit: 5, Window: time.Minute, Failure: resil.FailClosed, StoreTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	first, second := newLimiter(), newLimiter()
	admitted := 0
	for i := range 20 {
		if []*resil.SharedLimiter{first, second}[i%2].Allow(t.Context(), "key") {
			admitted++
		}
	}
	if admitted != 5 {
		t.Fatalf("admitted %d of a limit of 5", admitted)
	}
}
