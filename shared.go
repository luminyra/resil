package resil

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// CounterStore keeps counters that every process sees, for a
// [SharedLimiter]. A SharedLimiter keeps one counter per key and window and
// needs only two operations from the store, an atomic add that returns the
// new total and a read, so that a store can serve a call with one round
// trip: a Redis INCR, or a NATS 2.12 counter as github.com/luminyra/resil/nats
// implements it. [MemoryCounterStore] keeps the counters in the process, for
// tests and single processes.
//
// Implementations must be safe for concurrent use.
type CounterStore interface {
	// Add adds n to key's counter, creating it at zero first if it does not
	// exist, and returns the new total. The counter must stay readable for
	// at least ttl after it was created; it may be forgotten after that.
	Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error)

	// Load returns key's counter, or zero if it does not exist.
	Load(ctx context.Context, key string) (int64, error)
}

// MemoryCounterStore is a [CounterStore] in the process's memory. Use it in
// tests, and with a single process. Expired counters are swept once a
// second, by the next Add. It is safe for concurrent use.
type MemoryCounterStore struct {
	mu        sync.Mutex
	counters  map[string]*memCounter
	nextSweep time.Time
}

type memCounter struct {
	n       int64
	expires time.Time
}

// NewMemoryCounterStore returns an empty MemoryCounterStore.
func NewMemoryCounterStore() *MemoryCounterStore {
	return &MemoryCounterStore{counters: make(map[string]*memCounter)}
}

// Add adds n to key's counter and returns the new total.
func (s *MemoryCounterStore) Add(_ context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.After(s.nextSweep) {
		for k, c := range s.counters {
			if !c.expires.After(now) {
				delete(s.counters, k)
			}
		}
		s.nextSweep = now.Add(time.Second)
	}
	c, ok := s.counters[key]
	if !ok || !c.expires.After(now) {
		c = &memCounter{expires: now.Add(ttl)}
		s.counters[key] = c
	}
	c.n += n
	return c.n, nil
}

// Load returns key's counter, or zero.
func (s *MemoryCounterStore) Load(_ context.Context, key string) (int64, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.counters[key]; ok && c.expires.After(now) {
		return c.n, nil
	}
	return 0, nil
}

// Len returns how many counters the store holds, including expired ones
// not yet swept.
func (s *MemoryCounterStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.counters)
}

// SharedLimiterConfig configures a [SharedLimiter].
type SharedLimiterConfig struct {
	// Limit is how many calls per key may start within Window, across all
	// processes that share the store. It must be positive.
	Limit int

	// Window is the period Limit applies to. Zero means one second.
	Window time.Duration

	// Batch is how many calls a process books from the store at once, so
	// that it can admit the rest of the batch without a round trip. Zero
	// means 1: every admitted call is one round trip, and the limit is as
	// exact as the store. Larger batches save round trips at the cost of
	// admitting fewer calls than Limit when several processes see the same
	// key: each may hold up to Batch−1 booked calls it never uses. A batch
	// never admits more than Limit. Batch is capped at Limit.
	Batch int

	// Failure says what to do while the store cannot be reached. The zero
	// value, FailLocal, limits each process on its own meanwhile.
	Failure StoreFailure

	// StoreTimeout bounds each call to the store; a slower call counts as a
	// failure. Zero means DefaultStoreTimeout (100ms). After three failures
	// in a row the store is skipped for a second.
	StoreTimeout time.Duration

	// MaxKeys bounds the keys the limiter keeps local state for: its booked
	// calls and the previous window's count. Zero means DefaultMaxKeys.
	MaxKeys int

	// OnStoreError, when set, is called with every error from the store,
	// such as to log it. It must not block.
	OnStoreError func(error)
}

// Validate reports every invalid setting.
func (cfg SharedLimiterConfig) Validate() error {
	var errs []error
	if cfg.Limit <= 0 {
		errs = append(errs, fmt.Errorf("limit must be positive, got %d", cfg.Limit))
	}
	if cfg.Window < 0 {
		errs = append(errs, fmt.Errorf("window must not be negative, got %s", cfg.Window))
	} else if cfg.Window > 0 && cfg.Window < time.Millisecond {
		errs = append(errs, fmt.Errorf("window must be at least 1ms, got %s", cfg.Window))
	}
	if cfg.Batch < 0 {
		errs = append(errs, fmt.Errorf("batch must not be negative, got %d", cfg.Batch))
	}
	if err := cfg.Failure.validate(); err != nil {
		errs = append(errs, err)
	}
	if cfg.StoreTimeout < 0 {
		errs = append(errs, fmt.Errorf("store timeout must not be negative, got %s", cfg.StoreTimeout))
	}
	if cfg.MaxKeys < 0 {
		errs = append(errs, fmt.Errorf("max keys must not be negative, got %d", cfg.MaxKeys))
	}
	return errors.Join(errs...)
}

// SharedLimiter limits how often calls start per key, such as per user or
// per client address, across every process that shares its
// [CounterStore]: Limit calls per Window, wherever they arrive. Use it for
// anti-abuse limits that must hold however requests are spread over nodes,
// such as five sign-in attempts a minute per address. Calls beyond the
// limit fail fast with [ErrLimited]; there is no waiting.
//
// It counts with a sliding window approximated from two fixed windows, as
// Cloudflare does: a call is admitted when prev × (1 − elapsed/Window) +
// cur, the previous window's count weighted by how much of it still
// overlaps the last Window plus this call's position in the current one,
// is at most Limit. Each window's counter is one atomic add in the store.
//
// A process keeps, per key, the calls it has booked but not yet used, the
// previous window's count and the highest count it has seen, so that a key
// over its limit is rejected without a round trip, and only the first call
// of a window, or one that needs a new batch, goes to the store.
//
// A SharedLimiter is safe for concurrent use. Create one per limit and
// share it.
type SharedLimiter struct {
	name    string
	limit   int64
	window  time.Duration
	batch   int64
	failure StoreFailure
	remote  *counterTable
	local   *counterTable // under FailLocal, for when the store is down
}

// NewSharedLimiter returns a SharedLimiter that keeps its counters in
// store, under keys that start with name, or an error if cfg is invalid,
// store is nil or name is empty. Give limiters that share a store distinct
// names, such as "login" and "send".
func NewSharedLimiter(store CounterStore, name string, cfg SharedLimiterConfig) (*SharedLimiter, error) {
	err := cfg.Validate()
	if store == nil {
		err = errors.Join(err, errors.New("store is required"))
	}
	if name == "" {
		err = errors.Join(err, errors.New("name is required"))
	}
	if err != nil {
		return nil, fmt.Errorf("resil: invalid shared limiter config: %w", err)
	}
	if cfg.Window == 0 {
		cfg.Window = time.Second
	}
	if cfg.MaxKeys == 0 {
		cfg.MaxKeys = DefaultMaxKeys
	}
	l := &SharedLimiter{
		name:    name,
		limit:   int64(cfg.Limit),
		window:  cfg.Window,
		batch:   int64(min(max(cfg.Batch, 1), cfg.Limit)),
		failure: cfg.Failure,
		remote:  newCounterTable(store, newStoreGuard(cfg.StoreTimeout, cfg.OnStoreError), cfg.MaxKeys),
	}
	if cfg.Failure == FailLocal {
		l.local = newCounterTable(NewMemoryCounterStore(), nil, cfg.MaxKeys)
	}
	return l, nil
}

// Do runs op if key may start a call now and returns its error unchanged.
// It returns [ErrLimited] without calling op if key is over its limit, the
// cause of ctx if ctx has ended, and, under FailClosed, an error matching
// [ErrRejected] if the store cannot be reached.
func (l *SharedLimiter) Do(ctx context.Context, key string, op func(context.Context) error) error {
	_, err := l.Get(ctx, key, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [SharedLimiter.Do] for operations that return a value.
func (l *SharedLimiter) Get[T any](ctx context.Context, key string, op func(context.Context) (T, error)) (T, error) {
	if err := l.take(ctx, key); err != nil {
		var zero T
		return zero, err
	}
	return op(ctx)
}

// Allow takes a call from key's limit and reports whether one was free,
// such as in a handler that answers 429 when it is not. It reports false
// when ctx has ended, and follows the Failure policy when the store cannot
// be reached.
func (l *SharedLimiter) Allow(ctx context.Context, key string) bool {
	return l.take(ctx, key) == nil
}

func (l *SharedLimiter) take(ctx context.Context, key string) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	key = storeKey(l.name, key)
	ok, err := l.remote.take(ctx, l, key)
	if err != nil {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		switch l.failure {
		case FailOpen:
			return nil
		case FailClosed:
			return &storeError{err}
		}
		ok, _ = l.local.take(ctx, l, key) // a memory store does not fail
	}
	if !ok {
		return ErrLimited
	}
	return nil
}

// counterTable is the local state of a SharedLimiter for one store.
type counterTable struct {
	store   CounterStore
	guard   *storeGuard // nil for the local fallback
	maxKeys int

	mu      sync.Mutex
	entries map[string]*list.Element // of *counterEntry
	recent  list.List                // most recently used first
}

// counterEntry is what a process knows of one key in one window. Positions
// count the calls of a window from 1 across all processes; the process has
// booked positions next through end, and may use one once its weighted
// count is at most the limit.
type counterEntry struct {
	key  string
	lock chan struct{} // held across a call to the store
	win  atomic.Int64  // the window this state is for; evict reads it without lock
	prev int64         // the previous window's count, or -1 if not read
	seen int64         // the highest count of win this process has seen
	next int64         // the next booked position
	end  int64         // the last booked position; next > end when none
}

func newCounterTable(store CounterStore, guard *storeGuard, maxKeys int) *counterTable {
	return &counterTable{store: store, guard: guard, maxKeys: maxKeys, entries: make(map[string]*list.Element)}
}

func (t *counterTable) call(ctx context.Context, op func(context.Context) error) error {
	if t.guard == nil {
		return op(ctx)
	}
	return t.guard.do(ctx, op)
}

// entry returns key's entry, creating it, locked.
func (t *counterTable) entry(ctx context.Context, key string, win int64) (*counterEntry, error) {
	t.mu.Lock()
	var e *counterEntry
	if el, ok := t.entries[key]; ok {
		t.recent.MoveToFront(el)
		e = el.Value.(*counterEntry)
	} else {
		e = &counterEntry{key: key, lock: make(chan struct{}, 1), prev: -1, next: 1}
		e.win.Store(win)
		t.evict(win)
		t.entries[key] = t.recent.PushFront(e)
	}
	t.mu.Unlock()
	select {
	case e.lock <- struct{}{}:
		return e, nil
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
}

// evict makes room for one entry: it forgets up to two entries of earlier
// windows from the least recently used end, which keeps memory in step
// with the active keys, then the least recently used entry if the table is
// still full. t.mu is held.
func (t *counterTable) evict(win int64) {
	for range 2 {
		oldest := t.recent.Back()
		if oldest == nil || oldest.Value.(*counterEntry).win.Load() >= win {
			break
		}
		t.remove(oldest)
	}
	if t.recent.Len() >= t.maxKeys {
		t.remove(t.recent.Back())
	}
}

func (t *counterTable) remove(el *list.Element) {
	delete(t.entries, el.Value.(*counterEntry).key)
	t.recent.Remove(el)
}

// take reports whether key may start a call now, or the store's error.
func (t *counterTable) take(ctx context.Context, l *SharedLimiter, key string) (bool, error) {
	now := time.Now()
	win := now.UnixNano() / int64(l.window)
	// weight is the share of the previous window that still overlaps the
	// last Window.
	weight := 1 - float64(now.UnixNano()%int64(l.window))/float64(l.window)
	e, err := t.entry(ctx, key, win)
	if err != nil {
		return false, err
	}
	defer func() { <-e.lock }()

	if e.win.Load() != win {
		e.win.Store(win)
		e.prev, e.seen, e.next, e.end = -1, 0, 1, 0
	}
	fits := func(pos int64) bool {
		return float64(max(e.prev, 0))*weight+float64(pos) <= float64(l.limit)
	}
	if e.next <= e.end {
		// A booked position: use it if it fits now. Otherwise keep it,
		// since it fits once the previous window weighs less.
		if fits(e.next) {
			e.next++
			return true, nil
		}
		return false, nil
	}
	if e.seen >= l.limit || (e.prev >= 0 && !fits(e.seen+1)) {
		return false, nil // over the limit for the rest of the window, or for now
	}

	ttl := 2 * l.window // the counter is read as the previous window during the next one
	var total int64
	if err := t.call(ctx, func(ctx context.Context) error {
		var err error
		total, err = t.store.Add(ctx, counterKey(key, win), l.batch, ttl)
		return err
	}); err != nil {
		return false, err
	}
	e.seen = max(e.seen, total)
	first := total - l.batch + 1
	if first > l.limit {
		return false, nil
	}
	e.next, e.end = first, min(total, l.limit)
	if e.prev < 0 {
		var prev int64
		err := t.call(ctx, func(ctx context.Context) error {
			var err error
			prev, err = t.store.Load(ctx, counterKey(key, win-1))
			return err
		})
		if err == nil {
			e.prev = prev
		} else if ctx.Err() != nil {
			return false, context.Cause(ctx)
		}
		// Otherwise the current window counts alone this time, and the
		// previous one is read again with the next batch.
	}
	if fits(e.next) {
		e.next++
		return true, nil
	}
	return false, nil
}

// counterKey returns the store key of key's counter for window win.
func counterKey(key string, win int64) string {
	return key + "@" + strconv.FormatInt(win, 10)
}
