package resil

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// KeyedLimiter gives every key, such as a client address, an account or a
// tenant, its own token bucket with the same LimiterConfig. Use it to limit
// the requests your server accepts per caller, where a single [Limiter]
// would let one caller use up everyone's quota.
//
// It remembers at most maxKeys buckets. A bucket that has refilled is the
// same as a new one, so it is forgotten first; when more keys than maxKeys
// are still refilling, the least recently used is forgotten and that key
// starts again with a full bucket. A rejected call counts as a use, so a
// caller cannot push out its own bucket by being rejected. Size maxKeys above the number of keys you
// expect within one refill period. Nothing runs in the background, and a
// KeyedLimiter is safe for concurrent use.
//
// Keys longer than MaxKeyBytes are remembered by their hex SHA-256 digest
// instead, so a key taken from a request, however long, costs a bounded
// amount of memory. Distinct keys still get distinct buckets.
type KeyedLimiter struct {
	rate    rate
	maxWait time.Duration
	maxKeys int

	mu      sync.Mutex
	buckets map[string]*list.Element // of *keyedBucket
	recent  list.List                // most recently used first
	gens    uint64                   // generations handed out to buckets
}

// MaxKeyBytes is the longest key a [KeyedLimiter] stores as it is. Longer
// keys are stored as a 65-byte digest.
const MaxKeyBytes = 64

// bucketKey returns the map key for key: key itself, or its digest if it is
// longer than MaxKeyBytes.
func bucketKey(key string) string {
	if len(key) <= MaxKeyBytes {
		return key
	}
	return digestKey(key)
}

// digestKey returns "#" and the hex SHA-256 digest of key. It is longer than
// MaxKeyBytes, and a caller's key of that length is itself replaced by its
// digest, so no caller can name the state of another key by its digest.
func digestKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return "#" + hex.EncodeToString(sum[:])
}

type keyedBucket struct {
	key string
	tat time.Time
	gen uint64 // tells a bucket from a later one for the same key
}

// NewKeyedLimiter returns a KeyedLimiter that applies cfg to each key and
// remembers up to maxKeys buckets, or an error if cfg is invalid or maxKeys
// is not positive.
func NewKeyedLimiter(cfg LimiterConfig, maxKeys int) (*KeyedLimiter, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if maxKeys <= 0 {
		return nil, fmt.Errorf("resil: invalid keyed limiter: max keys must be positive, got %d", maxKeys)
	}
	return &KeyedLimiter{rate: newRate(cfg), maxWait: cfg.MaxWait, maxKeys: maxKeys, buckets: make(map[string]*list.Element)}, nil
}

// Do runs op once key's bucket has a token, like [Limiter.Do].
func (k *KeyedLimiter) Do(ctx context.Context, key string, op func(context.Context) error) error {
	_, err := k.Get(ctx, key, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [KeyedLimiter.Do] for operations that return a value.
func (k *KeyedLimiter) Get[T any](ctx context.Context, key string, op func(context.Context) (T, error)) (T, error) {
	if err := k.wait(ctx, key); err != nil {
		var zero T
		return zero, err
	}
	return op(ctx)
}

// Allow takes a token from key's bucket and reports true if one is available
// now, without waiting, like [Limiter.Allow].
func (k *KeyedLimiter) Allow(key string) bool {
	_, ok := k.reserve(bucketKey(key), 0)
	return ok
}

func (k *KeyedLimiter) wait(ctx context.Context, key string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	key = bucketKey(key)
	b, ok := k.reserve(key, waitLimit(ctx, k.maxWait))
	if !ok {
		return ErrLimited
	}
	if b.wait == 0 {
		return nil
	}
	if !Sleep(ctx, b.wait) {
		k.refund(key, b)
		return context.Cause(ctx)
	}
	return nil
}

// booking is a token booked from a bucket.
type booking struct {
	wait time.Duration // until the token is due
	tat  time.Time     // of the bucket, with this token booked
	gen  uint64        // of the bucket
}

// reserve books a token from key's bucket. It reports false, booking
// nothing, if the wait for it would exceed maxWait.
func (k *KeyedLimiter) reserve(key string, maxWait time.Duration) (booking, bool) {
	now := time.Now()
	k.mu.Lock()
	defer k.mu.Unlock()
	if e, found := k.buckets[key]; found {
		// A rejected key counts as used too: a caller who keeps being
		// rejected must not be able to push its own bucket out.
		k.recent.MoveToFront(e)
		b := e.Value.(*keyedBucket)
		tat, d, ok := k.rate.book(b.tat, now, maxWait)
		if ok {
			b.tat = tat
		}
		return booking{d, tat, b.gen}, ok
	}
	tat, d, ok := k.rate.book(time.Time{}, now, maxWait)
	if !ok {
		return booking{}, false
	}
	e := k.evict(now)
	if e == nil {
		e = k.recent.PushFront(&keyedBucket{})
	}
	b := e.Value.(*keyedBucket)
	k.gens++
	b.key, b.tat, b.gen = key, tat, k.gens
	k.buckets[key] = e
	return booking{d, tat, b.gen}, true
}

// evict makes room for a new bucket and returns a forgotten bucket's
// element, already at the front, to reuse for it, or nil. It forgets up to
// two refilled buckets from the least recently used end, which keeps memory
// in step with the active keys at a bounded cost per call, and then the
// least recently used bucket if the limiter is still full.
func (k *KeyedLimiter) evict(now time.Time) *list.Element {
	var spare *list.Element
	for range 2 {
		oldest := k.recent.Back()
		if oldest == nil || oldest == spare || oldest.Value.(*keyedBucket).tat.After(now) {
			break
		}
		delete(k.buckets, oldest.Value.(*keyedBucket).key)
		if spare == nil {
			spare = oldest
			k.recent.MoveToFront(spare)
		} else {
			k.recent.Remove(oldest)
		}
	}
	if spare == nil && k.recent.Len() >= k.maxKeys {
		spare = k.recent.Back()
		delete(k.buckets, spare.Value.(*keyedBucket).key)
		k.recent.MoveToFront(spare)
	}
	return spare
}

// refund returns the token of a call that gave up waiting to the bucket it
// booked from, unless a later call has booked from it since. A bucket that
// was forgotten meanwhile was full when it went, and a new bucket for the
// same key never had the token.
func (k *KeyedLimiter) refund(key string, booked booking) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if e, ok := k.buckets[key]; ok && e.Value.(*keyedBucket).gen == booked.gen {
		b := e.Value.(*keyedBucket)
		b.tat = k.rate.refund(b.tat, booked.tat)
	}
}
