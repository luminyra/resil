package redis_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/resil/redis"
	goredis "github.com/redis/go-redis/v9"
)

func TestCounterStoreNeedsAClient(t *testing.T) {
	if _, err := redis.NewCounterStore(redis.CounterConfig{}); err == nil {
		t.Fatal("made a store of no client")
	}
}

func TestConfigValidate(t *testing.T) {
	for _, url := range []string{"", "redis://localhost:6379/0", "rediss://:secret@redis.internal:6380/1"} {
		if err := (redis.Config{URL: url}).Validate(); err != nil {
			t.Errorf("%q: %v", url, err)
		}
	}
	for _, url := range []string{"localhost:6379", "http://localhost", "redis://:hunter2@host/no-such-database"} {
		err := (redis.Config{URL: url}).Validate()
		if err == nil {
			t.Errorf("%q was accepted", url)
		} else if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("the password is in the error: %v", err)
		}
	}
}

// A store that Open made owns its client, and ends each call with its context.
func TestOpen(t *testing.T) {
	for _, url := range []string{"", "not a URL"} {
		if _, err := redis.Open(redis.Config{URL: url}); err == nil {
			t.Errorf("opened %q", url)
		}
	}
	s, err := redis.Open(redis.Config{URL: "redis://" + silentServer(t) + "/0"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := s.Add(ctx, "a", 1, time.Minute); err == nil {
		t.Fatal("added")
	}
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("waited %s", waited)
	}
	if n, err := s.DeleteExpired(t.Context()); n != 0 || err != nil {
		t.Errorf("sweep: %d, %v", n, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(t.Context(), "a"); !errors.Is(err, goredis.ErrClosed) {
		t.Errorf("after Close: %v", err)
	}
}

// A client given to NewCounterStore stays its owner's.
func TestCloseLeavesABorrowedClient(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{})
	t.Cleanup(func() { _ = client.Close() })
	client.AddHook(answers{counters: map[string]int64{}, expiry: map[string]time.Duration{}})
	s, err := redis.NewCounterStore(redis.CounterConfig{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Load(t.Context(), "a"); err != nil {
		t.Errorf("the client was closed: %v", err)
	}
}

// A server that cannot be reached is an error from both calls, for the
// limiter's policy to answer.
func TestUnreachableServer(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialerRetries: 1, DialTimeout: time.Second})
	t.Cleanup(func() { _ = client.Close() })
	s, err := redis.NewCounterStore(redis.CounterConfig{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Add(t.Context(), "a", 1, time.Minute); err == nil {
		t.Error("added")
	}
	if _, err := s.Load(t.Context(), "a"); err == nil {
		t.Error("loaded")
	}
}

// silentServer accepts connections and answers nothing.
func silentServer(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(io.Discard, conn)
				_ = conn.Close()
			}()
		}
	}()
	return l.Addr().String()
}

// answers is a client hook that keeps counters in a map in place of a server.
type answers struct {
	counters map[string]int64
	expiry   map[string]time.Duration
}

func (a answers) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (a answers) ProcessHook(goredis.ProcessHook) goredis.ProcessHook {
	return func(_ context.Context, cmd goredis.Cmder) error {
		a.answer(cmd)
		return cmd.Err()
	}
}

func (a answers) ProcessPipelineHook(goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(_ context.Context, cmds []goredis.Cmder) error {
		for _, cmd := range cmds {
			a.answer(cmd)
		}
		return nil
	}
}

func (a answers) answer(cmd goredis.Cmder) {
	args := cmd.Args()
	switch cmd.Name() {
	case "set": // set key 0 ... nx
		name := args[1].(string)
		if _, ok := a.counters[name]; !ok {
			a.counters[name] = 0
			a.expiry[name] = time.Minute
		}
	case "incrby":
		name := args[1].(string)
		a.counters[name] += args[2].(int64)
		cmd.(*goredis.IntCmd).SetVal(a.counters[name])
	case "get":
		if n, ok := a.counters[args[1].(string)]; ok {
			cmd.(*goredis.StringCmd).SetVal(strconv.FormatInt(n, 10))
		} else {
			cmd.SetErr(goredis.Nil)
		}
	}
}

func TestCounters(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{})
	t.Cleanup(func() { _ = client.Close() })
	server := answers{counters: map[string]int64{}, expiry: map[string]time.Duration{}}
	client.AddHook(server)
	s, err := redis.NewCounterStore(redis.CounterConfig{Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := s.Load(t.Context(), "a"); n != 0 || err != nil {
		t.Fatalf("a counter that is not: %d, %v", n, err)
	}
	for want := int64(2); want <= 4; want += 2 {
		if n, err := s.Add(t.Context(), "a", 2, time.Minute); n != want || err != nil {
			t.Fatalf("got %d, %v", n, err)
		}
	}
	if n, err := s.Load(t.Context(), "a"); n != 4 || err != nil {
		t.Fatalf("got %d, %v", n, err)
	}
	if _, ok := server.counters[redis.DefaultPrefix+"a"]; !ok {
		t.Errorf("keys: %v", server.counters)
	}
}
