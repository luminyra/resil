// Package redis keeps the counters of resil's SharedLimiter in Redis, or in a
// server that speaks its protocol, such as Valkey.
package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/veto"
	goredis "github.com/redis/go-redis/v9"
)

// DefaultPrefix starts the keys of a CounterStore that is given none.
const DefaultPrefix = "resil:"

// CounterConfig sets up a CounterStore.
type CounterConfig struct {
	// Client is the application's client: of a single server, a cluster or
	// sentinels. Required. The caller closes it.
	//
	// Set its ContextTimeoutEnabled option: go-redis otherwise ignores the
	// deadline of a context, and a server that stops answering holds each
	// call for the client's ReadTimeout, not the limiter's StoreTimeout.
	Client goredis.UniversalClient
	// Prefix starts every key the store writes, to keep them apart from the
	// application's own. Empty selects DefaultPrefix.
	Prefix string
}

// Config names the Redis of a CounterStore that Open makes, as a program's
// configuration file does.
type Config struct {
	// URL is the server's, such as redis://:password@localhost:6379/0, or
	// rediss:// for TLS. It may carry go-redis's options in its query. Empty
	// names no server, which a program with another store may offer.
	URL string `toml:"url" json:"url" secret:"true" usage:"redis:// or rediss:// URL; empty uses no Redis"`
	// Prefix starts every key the store writes. Empty selects DefaultPrefix.
	Prefix string `toml:"prefix" json:"prefix" usage:"start of every key written to Redis"`
}

// Validate reports a URL that go-redis cannot read. The error leaves the URL
// out, as it may hold a password.
func (c Config) Validate() error {
	return veto.Field("url", c.URL, func(s string) error {
		if s != "" {
			if _, err := goredis.ParseURL(s); err != nil {
				return veto.Fail("INVALID_URL", "must be a URL such as redis://:password@localhost:6379/0")
			}
		}
		return nil
	})
}

// CounterStore is a resil.CounterStore in Redis. Each counter is a key that
// expires by itself, so nothing needs sweeping. It is safe for concurrent
// use.
type CounterStore struct {
	client goredis.UniversalClient
	prefix string
	owned  bool // Close closes the client that Open made
}

var _ resil.CounterStore = (*CounterStore)(nil)

// NewCounterStore returns a CounterStore on the client. It does not reach the
// server, so that a program can start while Redis is down and leave the
// limiter's Failure policy to decide.
func NewCounterStore(cfg CounterConfig) (*CounterStore, error) {
	if cfg.Client == nil {
		return nil, errors.New("resil/redis: Client is required")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = DefaultPrefix
	}
	return &CounterStore{client: cfg.Client, prefix: cfg.Prefix}, nil
}

// Open returns a CounterStore on a client of its own for the server cfg
// names, whose calls end with their context; Close closes it. As
// NewCounterStore, it does not reach the server.
func Open(cfg Config) (*CounterStore, error) {
	if cfg.URL == "" {
		return nil, errors.New("resil/redis: URL is required")
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("resil/redis: %w", err)
	}
	options, err := goredis.ParseURL(cfg.URL)
	if err != nil {
		return nil, errors.New("resil/redis: invalid URL")
	}
	// Without it a server that stops answering holds each call for the
	// client's read timeout, not the limiter's StoreTimeout.
	options.ContextTimeoutEnabled = true
	s, err := NewCounterStore(CounterConfig{Client: goredis.NewClient(options), Prefix: cfg.Prefix})
	if err != nil {
		return nil, err
	}
	s.owned = true
	return s, nil
}

// Close closes the client of a store that Open made. It leaves the client
// given to NewCounterStore to its owner.
func (s *CounterStore) Close() error {
	if !s.owned {
		return nil
	}
	return s.client.Close()
}

// DeleteExpired does nothing, as Redis removes expired counters itself. It
// lets a program sweep this store as it does a resil.SQLCounterStore.
func (s *CounterStore) DeleteExpired(context.Context) (int64, error) { return 0, nil }

// Add adds n to key's counter and returns the new total, in one round trip. A
// new counter expires after ttl; adding to it leaves its expiry alone.
func (s *CounterStore) Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	name := s.prefix + key
	var total *goredis.IntCmd
	// In one transaction, so that no counter is left without an expiry.
	_, err := s.client.TxPipelined(ctx, func(p goredis.Pipeliner) error {
		// SET NX rather than EXPIRE NX, which needs Redis 7.
		p.SetNX(ctx, name, 0, max(ttl, time.Millisecond))
		total = p.IncrBy(ctx, name, n)
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("resil/redis: add to counter %q: %w", key, err)
	}
	return total.Val(), nil
}

// Load returns key's counter, or zero if it does not exist.
func (s *CounterStore) Load(ctx context.Context, key string) (int64, error) {
	total, err := s.client.Get(ctx, s.prefix+key).Int64()
	if errors.Is(err, goredis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("resil/redis: load counter %q: %w", key, err)
	}
	return total, nil
}
