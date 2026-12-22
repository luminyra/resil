package resil

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
)

// ErrBanned is returned by [Bans.Do] and [Bans.Get] for a key that is
// banned. It matches [ErrRejected].
var ErrBanned error = &rejection{"resil: banned"}

// BanRecord is what a [Bans] stores for a key: its recent violations, how
// many of its bans have not yet been forgiven, and when its latest ban
// ends. Stores keep it as it is, such as in JSON.
type BanRecord struct {
	// Violations holds the times of the key's recent violations, oldest
	// first: those within BanConfig.Window since its latest ban.
	Violations []time.Time `json:"violations,omitempty"`

	// Level is how many bans the key has had, as of Until. One is forgiven
	// for every BanConfig.Forgive after Until.
	Level int `json:"level,omitempty"`

	// Until is when the key's latest ban ends, or zero if it has not been
	// banned.
	Until time.Time `json:"until,omitzero"`
}

// level returns how many of r's bans are not yet forgiven at now.
func (r BanRecord) level(now time.Time, forgive time.Duration) int {
	if r.Level == 0 || !now.After(r.Until) {
		return r.Level
	}
	return max(r.Level-int(now.Sub(r.Until)/forgive), 0)
}

// BanStore keeps the records of a [Bans] where every process sees them.
// Writes compare a revision, so that processes recording violations of one
// key at once do not overwrite each other: a JetStream key-value bucket as
// github.com/luminyra/resil/nats implements it, or an etcd or SQL table.
// [MemoryBanStore] keeps the records in the process.
//
// Implementations must be safe for concurrent use.
type BanStore interface {
	// Load returns key's record and its revision, or a zero record and
	// revision zero if there is none.
	Load(ctx context.Context, key string) (BanRecord, uint64, error)

	// Store writes key's record if its revision is still rev, zero meaning
	// that there is no record, and returns the new revision. It returns
	// ErrStoreConflict if the record has changed. The store may forget the
	// record ttl after the write.
	Store(ctx context.Context, key string, rec BanRecord, rev uint64, ttl time.Duration) (uint64, error)

	// Delete removes key's record and returns the revision of the removal.
	Delete(ctx context.Context, key string) (uint64, error)
}

// BanWatcher is a [BanStore] that reports changes, so that a [Bans] can keep
// every active ban in the process and answer [Bans.Banned] without asking
// the store. See [Bans.Watch].
type BanWatcher interface {
	// Watch calls fn with every record in the store, then calls ready, then
	// calls fn for each change, in revision order, until ctx ends or the
	// watch fails. A removed or expired record is reported as a zero
	// record. fn must not call the store.
	Watch(ctx context.Context, ready func(), fn func(key string, rec BanRecord, rev uint64)) error
}

// MemoryBanStore is a [BanStore] and [BanWatcher] in the process's memory.
// Use it in tests and with a single process. It is safe for concurrent use.
type MemoryBanStore struct {
	mu       sync.Mutex
	rev      uint64
	records  map[string]memBan
	watchers map[*memWatcher]struct{}
}

type memBan struct {
	rec     BanRecord
	rev     uint64
	expires time.Time
}

type memWatcher struct {
	fn func(string, BanRecord, uint64)
}

// NewMemoryBanStore returns an empty MemoryBanStore.
func NewMemoryBanStore() *MemoryBanStore {
	return &MemoryBanStore{records: make(map[string]memBan), watchers: make(map[*memWatcher]struct{})}
}

// get returns key's live record. s.mu is held.
func (s *MemoryBanStore) get(key string, now time.Time) (memBan, bool) {
	b, ok := s.records[key]
	if ok && !b.expires.After(now) {
		delete(s.records, key)
		return memBan{}, false
	}
	return b, ok
}

// Load returns key's record and revision.
func (s *MemoryBanStore) Load(_ context.Context, key string) (BanRecord, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, _ := s.get(key, time.Now())
	b.rec.Violations = slices.Clone(b.rec.Violations)
	return b.rec, b.rev, nil
}

// Store writes key's record if its revision is still rev.
func (s *MemoryBanStore) Store(_ context.Context, key string, rec BanRecord, rev uint64, ttl time.Duration) (uint64, error) {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, _ := s.get(key, now); b.rev != rev {
		return 0, ErrStoreConflict
	}
	s.rev++
	rec.Violations = slices.Clone(rec.Violations)
	s.records[key] = memBan{rec: rec, rev: s.rev, expires: now.Add(ttl)}
	s.notify(key, rec)
	return s.rev, nil
}

// Delete removes key's record.
func (s *MemoryBanStore) Delete(_ context.Context, key string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.get(key, time.Now()); !ok {
		return s.rev, nil
	}
	delete(s.records, key)
	s.rev++
	s.notify(key, BanRecord{})
	return s.rev, nil
}

// notify reports a change to the watchers. s.mu is held.
func (s *MemoryBanStore) notify(key string, rec BanRecord) {
	for w := range s.watchers {
		w.fn(key, rec, s.rev)
	}
}

// Watch reports the records, then every change, until ctx ends.
func (s *MemoryBanStore) Watch(ctx context.Context, ready func(), fn func(key string, rec BanRecord, rev uint64)) error {
	w := &memWatcher{fn: fn}
	s.mu.Lock()
	now := time.Now()
	for _, key := range slices.Sorted(maps.Keys(s.records)) {
		if b, ok := s.get(key, now); ok {
			fn(key, b.rec, b.rev)
		}
	}
	s.watchers[w] = struct{}{}
	ready()
	s.mu.Unlock()
	<-ctx.Done()
	s.mu.Lock()
	delete(s.watchers, w)
	s.mu.Unlock()
	return context.Cause(ctx)
}

// BanConfig configures a [Bans]. The zero value is valid: five violations
// within a minute ban a key for one minute, then 30 minutes, then an hour
// for every ban after that, and one ban is forgiven for each day without
// one.
type BanConfig struct {
	// Threshold is how many violations within Window ban a key. Zero means
	// 5; 1 bans a key at its first violation.
	Threshold int

	// Window is how long a violation counts toward Threshold. Zero means
	// one minute.
	Window time.Duration

	// Ladder holds the ban durations: the first ban lasts Ladder[0], the
	// next Ladder[1], and so on, with the last repeated. Every entry must
	// be positive. Empty means 1m, 30m, 60m.
	Ladder []time.Duration

	// Forgive is how long after a ban ends one step of the ladder is
	// forgiven, so that a key that behaves comes down the ladder again.
	// Zero means 24 hours.
	Forgive time.Duration

	// Failure says what to do while the store cannot be reached. The zero
	// value, FailLocal, records violations and bans in the process
	// meanwhile.
	Failure StoreFailure

	// StoreTimeout bounds each call to the store; a slower call counts as a
	// failure. Zero means DefaultStoreTimeout (100ms). After three failures
	// in a row the store is skipped for a second.
	StoreTimeout time.Duration

	// CacheTTL is how long Banned trusts what it last read from the store
	// for a key, while [Bans.Watch] is not running. A ban recorded by
	// another process, or lifted there, takes effect here within CacheTTL.
	// Zero means one second.
	CacheTTL time.Duration

	// MaxKeys bounds the keys whose state is cached. Zero means
	// DefaultMaxKeys.
	MaxKeys int

	// OnBan, when set, is called when a call to Violation or Ban starts a
	// ban, with the key as the caller gave it and the ban's duration, such as to log it or to
	// close the key's connections. It must not block.
	OnBan func(key string, d time.Duration)

	// OnStoreError, when set, is called with every error from the store,
	// such as to log it. It must not block.
	OnStoreError func(error)
}

// Validate reports every invalid setting.
func (cfg BanConfig) Validate() error {
	var errs []error
	if cfg.Threshold < 0 {
		errs = append(errs, fmt.Errorf("threshold must not be negative, got %d", cfg.Threshold))
	}
	if cfg.Window < 0 {
		errs = append(errs, fmt.Errorf("window must not be negative, got %s", cfg.Window))
	}
	for i, d := range cfg.Ladder {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("ladder[%d] must be positive, got %s", i, d))
		}
	}
	if cfg.Forgive < 0 {
		errs = append(errs, fmt.Errorf("forgive must not be negative, got %s", cfg.Forgive))
	}
	if err := cfg.Failure.validate(); err != nil {
		errs = append(errs, err)
	}
	if cfg.StoreTimeout < 0 {
		errs = append(errs, fmt.Errorf("store timeout must not be negative, got %s", cfg.StoreTimeout))
	}
	if cfg.CacheTTL < 0 {
		errs = append(errs, fmt.Errorf("cache ttl must not be negative, got %s", cfg.CacheTTL))
	}
	if cfg.MaxKeys < 0 {
		errs = append(errs, fmt.Errorf("max keys must not be negative, got %d", cfg.MaxKeys))
	}
	return errors.Join(errs...)
}

// DefaultLadder is the ban ladder of a BanConfig that sets none: one
// minute, 30 minutes, then an hour.
var DefaultLadder = []time.Duration{time.Minute, 30 * time.Minute, time.Hour}

// Bans bans keys, such as users or client addresses, that keep
// misbehaving: record each violation, such as a rejected send or a failed
// sign-in, with [Bans.Violation], and once a key has Threshold violations
// within Window it is banned for the next duration on the ladder, 1, 30
// and 60 minutes by default. A key comes one step down the ladder for each
// Forgive period after a ban, and [Bans.Unban] lifts a ban and forgets the
// key.
//
// Records live in a [BanStore], so a ban recorded by one process holds in
// all of them. [Bans.Banned] answers from a local cache: with
// [Bans.Watch] running on a store that is a [BanWatcher], from a copy of
// every active ban, so that it never waits on the network; otherwise from
// what it read from the store within CacheTTL.
//
// A Bans is safe for concurrent use. Create one per kind of violation and
// share it.
type Bans struct {
	name      string
	prefix    string // of this Bans' store keys
	threshold int
	window    time.Duration
	ladder    []time.Duration
	forgive   time.Duration
	failure   StoreFailure
	cacheTTL  time.Duration
	maxKeys   int
	onBan     func(string, time.Duration)
	store     BanStore
	guard     *storeGuard
	local     *MemoryBanStore // under FailLocal, for when the store is down

	mu        sync.Mutex
	cache     map[string]cachedBan // by store key
	replica   map[string]cachedBan // by store key, while watching; checked holds the revision
	watching  int                  // running Watch calls
	synced    bool                 // replica holds every active ban
	lastSweep time.Time
}

type cachedBan struct {
	until   time.Time
	checked time.Time // when it was read, for the cache
	rev     uint64    // its revision, for the replica
}

// NewBans returns a Bans that keeps its records in store, under keys that
// start with name, or an error if cfg is invalid, store is nil or name is
// empty.
func NewBans(store BanStore, name string, cfg BanConfig) (*Bans, error) {
	err := cfg.Validate()
	if store == nil {
		err = errors.Join(err, errors.New("store is required"))
	}
	if name == "" {
		err = errors.Join(err, errors.New("name is required"))
	}
	if err != nil {
		return nil, fmt.Errorf("resil: invalid ban config: %w", err)
	}
	b := &Bans{
		name:      name,
		prefix:    storeKey(name, ""),
		threshold: cfg.Threshold,
		window:    cfg.Window,
		ladder:    slices.Clone(cfg.Ladder),
		forgive:   cfg.Forgive,
		failure:   cfg.Failure,
		cacheTTL:  cfg.CacheTTL,
		maxKeys:   cfg.MaxKeys,
		onBan:     cfg.OnBan,
		store:     store,
		guard:     newStoreGuard(cfg.StoreTimeout, cfg.OnStoreError),
		cache:     make(map[string]cachedBan),
	}
	if b.threshold == 0 {
		b.threshold = 5
	}
	if b.window == 0 {
		b.window = time.Minute
	}
	if len(b.ladder) == 0 {
		b.ladder = slices.Clone(DefaultLadder)
	}
	if b.forgive == 0 {
		b.forgive = 24 * time.Hour
	}
	if b.cacheTTL == 0 {
		b.cacheTTL = time.Second
	}
	if b.maxKeys == 0 {
		b.maxKeys = DefaultMaxKeys
	}
	if cfg.Failure == FailLocal {
		b.local = NewMemoryBanStore()
	}
	return b, nil
}

// Do runs op unless key is banned and returns its error unchanged. It
// returns [ErrBanned] without calling op if key is banned, and the cause of
// ctx if ctx has ended.
func (b *Bans) Do(ctx context.Context, key string, op func(context.Context) error) error {
	_, err := b.Get(ctx, key, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, op(ctx)
	})
	return err
}

// Get is like [Bans.Do] for operations that return a value.
func (b *Bans) Get[T any](ctx context.Context, key string, op func(context.Context) (T, error)) (T, error) {
	var zero T
	if ctx.Err() != nil {
		return zero, context.Cause(ctx)
	}
	if _, banned := b.Banned(ctx, key); banned {
		if ctx.Err() != nil {
			return zero, context.Cause(ctx)
		}
		return zero, ErrBanned
	}
	return op(ctx)
}

// Banned reports whether key is banned and for how much longer. It answers
// from the process's cache when it can: always while [Bans.Watch] is
// running, and otherwise when it read the key from the store within
// CacheTTL. While the store cannot be reached, a ban this process knows of
// still holds until it ends; beyond that, FailClosed reports every key as
// banned, with a duration of zero, and the other policies report it as not
// banned unless FailLocal recorded a ban in the process.
func (b *Bans) Banned(ctx context.Context, key string) (time.Duration, bool) {
	sk := storeKey(b.name, key)
	now := time.Now()
	if b.local != nil {
		if rec, _, _ := b.local.Load(ctx, sk); rec.Until.After(now) {
			return rec.Until.Sub(now), true
		}
	}
	if d, ok, fresh := b.known(sk, now); fresh {
		return d, ok
	}
	var rec BanRecord
	err := b.guard.do(ctx, func(ctx context.Context) error {
		var err error
		rec, _, err = b.store.Load(ctx, sk)
		return err
	})
	if err != nil {
		b.mu.Lock()
		c, ok := b.cache[sk]
		b.mu.Unlock()
		if ok && c.until.After(now) {
			return c.until.Sub(now), true
		}
		return 0, b.failure == FailClosed
	}
	b.remember(sk, rec.Until, 0, now)
	if rec.Until.After(now) {
		return rec.Until.Sub(now), true
	}
	return 0, false
}

// known returns what the process knows of key's ban, and whether that is
// fresh enough to answer without the store.
func (b *Bans) known(sk string, now time.Time) (d time.Duration, banned, fresh bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.synced {
		r, ok := b.replica[sk]
		if ok && r.until.After(now) {
			return r.until.Sub(now), true, true
		}
		return 0, false, true
	}
	c, ok := b.cache[sk]
	if !ok || now.Sub(c.checked) >= b.cacheTTL {
		return 0, false, false
	}
	if c.until.After(now) {
		return c.until.Sub(now), true, true
	}
	return 0, false, true
}

// remember caches what the store holds for key, and passes it to the
// replica if one is kept. rev is zero when unknown.
func (b *Bans) remember(sk string, until time.Time, rev uint64, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.cache[sk]; !ok && len(b.cache) >= b.maxKeys {
		b.shrinkCache(now)
	}
	b.cache[sk] = cachedBan{until: until, checked: now}
	if rev != 0 && b.replica != nil {
		b.applyReplica(sk, until, rev, now)
	}
}

// shrinkCache makes room in a full cache: it forgets stale entries, then,
// if the cache is still full, a tenth of it. b.mu is held.
func (b *Bans) shrinkCache(now time.Time) {
	maps.DeleteFunc(b.cache, func(_ string, c cachedBan) bool {
		return now.Sub(c.checked) >= b.cacheTTL && !c.until.After(now)
	})
	if n := len(b.cache) - b.maxKeys*9/10; n > 0 {
		for k := range b.cache {
			delete(b.cache, k)
			if n--; n == 0 {
				break
			}
		}
	}
}

// applyReplica records a change in the replica unless it is older than
// what the replica holds. b.mu is held.
func (b *Bans) applyReplica(sk string, until time.Time, rev uint64, now time.Time) {
	if now.Sub(b.lastSweep) >= time.Minute {
		maps.DeleteFunc(b.replica, func(_ string, r cachedBan) bool { return !r.until.After(now) })
		b.lastSweep = now
	}
	if r, ok := b.replica[sk]; ok && r.rev > rev {
		return
	}
	if until.After(now) {
		b.replica[sk] = cachedBan{until: until, rev: rev}
	} else {
		delete(b.replica, sk)
	}
}

// Violation records a violation by key, bans key if it has reached
// Threshold, and returns how long key is banned for: the new ban's
// duration, what is left of a ban already in force (which a violation does
// not lengthen), or zero. While the store cannot be reached, FailLocal
// records the violation in the process; the other policies return the
// store's error.
func (b *Bans) Violation(ctx context.Context, key string) (time.Duration, error) {
	if d, banned, fresh := b.known(storeKey(b.name, key), time.Now()); fresh && banned {
		return d, nil
	}
	return b.update(ctx, key, func(rec BanRecord, now time.Time) BanRecord {
		lvl := rec.level(now, b.forgive)
		vs := slices.DeleteFunc(rec.Violations, func(t time.Time) bool { return now.Sub(t) >= b.window })
		vs = append(vs, now)
		if len(vs) >= b.threshold {
			return b.ban(lvl, now)
		}
		rec.Violations = vs
		return rec
	})
}

// Ban bans key at once, for the next duration on its ladder, and returns
// the ban's duration, or what is left of a ban already in force. While the
// store cannot be reached, it behaves as Violation does.
func (b *Bans) Ban(ctx context.Context, key string) (time.Duration, error) {
	return b.update(ctx, key, func(rec BanRecord, now time.Time) BanRecord {
		return b.ban(rec.level(now, b.forgive), now)
	})
}

// ban returns the record of a key banned at now with lvl unforgiven bans.
func (b *Bans) ban(lvl int, now time.Time) BanRecord {
	return BanRecord{Level: lvl + 1, Until: now.Add(b.ladder[min(lvl, len(b.ladder)-1)])}
}

// maxUpdates bounds the attempts of a write that keeps conflicting.
const maxUpdates = 64

// conflictPause returns how long a write waits after its attempt-th conflict
// before it reads the record again: a random pause that doubles with each
// conflict, so writers that collide spread out instead of retrying in step.
func conflictPause(attempt int) time.Duration {
	return time.Duration(rand.Int64N(int64(100*time.Microsecond) << min(attempt, 6)))
}

// update applies change to key's record, unless key is banned, retrying
// when another process wrote first, and returns how long key is banned for.
func (b *Bans) update(ctx context.Context, key string, change func(BanRecord, time.Time) BanRecord) (time.Duration, error) {
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	sk := storeKey(b.name, key)
	until, now, rev, err := b.write(ctx, b.store, b.guard, key, change)
	if err != nil {
		if ctx.Err() != nil || b.local == nil || errors.Is(err, ErrStoreConflict) {
			return 0, err
		}
		until, now, _, _ = b.write(ctx, b.local, nil, key, change)
		rev = 0
	}
	if rev != 0 {
		b.remember(sk, until, rev, now)
	}
	if until.After(now) {
		return until.Sub(now), nil
	}
	return 0, nil
}

// write applies change to key's record in store and returns when key's ban
// ends, the time it decided at, and the record's revision.
func (b *Bans) write(ctx context.Context, store BanStore, guard *storeGuard, key string, change func(BanRecord, time.Time) BanRecord) (until, now time.Time, rev uint64, err error) {
	sk := storeKey(b.name, key)
	call := func(op func(context.Context) error) error {
		if guard == nil {
			return op(ctx)
		}
		return guard.do(ctx, op)
	}
	for attempt := range maxUpdates {
		var rec BanRecord
		if err := call(func(ctx context.Context) error {
			var err error
			rec, rev, err = store.Load(ctx, sk)
			return err
		}); err != nil {
			return time.Time{}, time.Time{}, 0, err
		}
		now = time.Now()
		if rec.Until.After(now) {
			return rec.Until, now, rev, nil // a ban in force is left alone
		}
		next := change(rec, now)
		err = call(func(ctx context.Context) error {
			var err error
			rev, err = store.Store(ctx, sk, next, rev, b.ttl(next, now))
			return err
		})
		if errors.Is(err, ErrStoreConflict) {
			if !Sleep(ctx, conflictPause(attempt)) {
				return time.Time{}, time.Time{}, 0, context.Cause(ctx)
			}
			continue
		}
		if err != nil {
			return time.Time{}, time.Time{}, 0, err
		}
		if next.Until.After(now) && b.onBan != nil {
			b.onBan(key, next.Until.Sub(now))
		}
		return next.Until, now, rev, nil
	}
	return time.Time{}, time.Time{}, 0, fmt.Errorf("resil: ban record of %q changed %d times in a row: %w", sk, maxUpdates, ErrStoreConflict)
}

// ttl returns how long rec must be kept: until its last violation stops
// counting and every ban is forgiven, and at least a second.
func (b *Bans) ttl(rec BanRecord, now time.Time) time.Duration {
	var end time.Time
	if n := len(rec.Violations); n > 0 {
		end = rec.Violations[n-1].Add(b.window)
	}
	if rec.Level > 0 {
		forgiven := rec.Until.Add(time.Duration(rec.Level) * b.forgive)
		if forgiven.After(end) {
			end = forgiven
		}
	}
	return max(end.Sub(now), time.Second)
}

// Unban lifts key's ban, if any, and forgets its violations and its place
// on the ladder. It returns the store's error if the store cannot be
// reached; a ban recorded in the process under FailLocal is lifted anyway.
func (b *Bans) Unban(ctx context.Context, key string) error {
	sk := storeKey(b.name, key)
	if b.local != nil {
		_, _ = b.local.Delete(ctx, sk) // a MemoryBanStore never fails
	}
	var rev uint64
	err := b.guard.do(ctx, func(ctx context.Context) error {
		var err error
		rev, err = b.store.Delete(ctx, sk)
		return err
	})
	if err != nil {
		return err
	}
	now := time.Now()
	b.remember(sk, time.Time{}, rev, now)
	return nil
}

// Watch keeps a copy of every active ban in the process until ctx ends or
// the watch fails, so that Banned answers without the store. Run it on a
// goroutine of its own, such as for the life of the server, and run it
// again if it returns while ctx is live. Until it has read every record,
// and after it returns, Banned asks the store as without it. It returns an
// error at once if the store is not a [BanWatcher].
func (b *Bans) Watch(ctx context.Context) error {
	w, ok := b.store.(BanWatcher)
	if !ok {
		return fmt.Errorf("resil: ban store %T cannot watch", b.store)
	}
	b.mu.Lock()
	if b.watching > 0 {
		b.mu.Unlock()
		return errors.New("resil: bans are already being watched")
	}
	b.watching++
	b.replica = make(map[string]cachedBan)
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.watching--
		b.replica, b.synced = nil, false
		b.mu.Unlock()
	}()
	return w.Watch(ctx, func() {
		b.mu.Lock()
		b.synced = true
		b.mu.Unlock()
	}, func(sk string, rec BanRecord, rev uint64) {
		if !strings.HasPrefix(sk, b.prefix) {
			return
		}
		b.mu.Lock()
		b.applyReplica(sk, rec.Until, rev, time.Now())
		b.mu.Unlock()
	})
}
