package nats

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// fakeJS applies publishes as a JetStream server does for a counter stream
// and a key-value bucket, without a server.
type fakeJS struct {
	jetstream.JetStream
	mu sync.Mutex

	streamCfg  jetstream.StreamConfig
	counters   map[string]int64
	failStream error
	failPub    error
	badAck     bool

	kv *fakeKV
}

func newFakeJS() *fakeJS {
	js := &fakeJS{counters: map[string]int64{}}
	js.kv = &fakeKV{js: js, keys: map[string]*fakeEntry{}}
	return js
}

func (f *fakeJS) CreateOrUpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	f.streamCfg = cfg
	if f.failStream != nil {
		return nil, f.failStream
	}
	return &fakeStream{js: f}, nil
}

func (f *fakeJS) CreateOrUpdateKeyValue(_ context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	f.kv.cfg = cfg
	if f.kv.failNew != nil {
		return nil, f.kv.failNew
	}
	return f.kv, nil
}

func (f *fakeJS) PublishMsg(_ context.Context, m *natsgo.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failPub != nil {
		return nil, f.failPub
	}
	if key, ok := strings.CutPrefix(m.Subject, "$KV.resil_bans."); ok {
		return f.kv.publish(key, m)
	}
	incr := m.Header.Get(incrHeader)
	n, err := strconv.ParseInt(incr, 10, 64)
	if err != nil || len(m.Data) > 0 {
		return nil, &jetstream.APIError{Code: 400, Description: "invalid counter increment"}
	}
	f.counters[m.Subject] += n
	if f.badAck {
		return &jetstream.PubAck{}, nil
	}
	return &jetstream.PubAck{Value: strconv.FormatInt(f.counters[m.Subject], 10)}, nil
}

type fakeStream struct {
	jetstream.Stream
	js      *fakeJS
	failGet error
	rawData []byte
}

func (s *fakeStream) GetLastMsgForSubject(_ context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	s.js.mu.Lock()
	defer s.js.mu.Unlock()
	if s.failGet != nil {
		return nil, s.failGet
	}
	if s.rawData != nil {
		return &jetstream.RawStreamMsg{Subject: subject, Data: s.rawData}, nil
	}
	n, ok := s.js.counters[subject]
	if !ok {
		return nil, jetstream.ErrMsgNotFound
	}
	return &jetstream.RawStreamMsg{Subject: subject, Data: []byte(`{"val":"` + strconv.FormatInt(n, 10) + `"}`)}, nil
}

// fakeEntry is the latest message of a key.
type fakeEntry struct {
	key   string
	value []byte
	rev   uint64
	op    jetstream.KeyValueOp
	ttl   string
}

func (e *fakeEntry) Bucket() string                  { return "resil_bans" }
func (e *fakeEntry) Key() string                     { return e.key }
func (e *fakeEntry) Value() []byte                   { return e.value }
func (e *fakeEntry) Revision() uint64                { return e.rev }
func (e *fakeEntry) Created() time.Time              { return time.Time{} }
func (e *fakeEntry) Delta() uint64                   { return 0 }
func (e *fakeEntry) Operation() jetstream.KeyValueOp { return e.op }

// fakeKV keeps the latest message of each key, with compare-and-set as a
// stream applies it. Its JetStream's mutex guards it.
type fakeKV struct {
	jetstream.KeyValue
	js       *fakeJS
	cfg      jetstream.KeyValueConfig
	rev      uint64
	keys     map[string]*fakeEntry
	watchers []chan jetstream.KeyValueEntry
	failNew  error
	failGet  error
	failW    error
	closeW   bool
}

func (f *fakeKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	f.js.mu.Lock()
	defer f.js.mu.Unlock()
	if f.failGet != nil {
		return nil, f.failGet
	}
	e, ok := f.keys[key]
	if !ok || e.op != jetstream.KeyValuePut {
		return nil, jetstream.ErrKeyNotFound
	}
	c := *e
	return &c, nil
}

func (f *fakeKV) put(key string, value []byte, op jetstream.KeyValueOp, ttl string) uint64 {
	f.rev++
	e := &fakeEntry{key: key, value: value, rev: f.rev, op: op, ttl: ttl}
	f.keys[key] = e
	for _, w := range f.watchers {
		w <- e
	}
	return f.rev
}

func (f *fakeKV) Create(_ context.Context, key string, value []byte, opts ...jetstream.KVCreateOpt) (uint64, error) {
	f.js.mu.Lock()
	defer f.js.mu.Unlock()
	if f.js.failPub != nil {
		return 0, f.js.failPub
	}
	if e, ok := f.keys[key]; ok && e.op == jetstream.KeyValuePut {
		return 0, jetstream.ErrKeyExists
	}
	return f.put(key, value, jetstream.KeyValuePut, "create"), nil
}

// publish applies a raw publish to the bucket. f.js.mu is held.
func (f *fakeKV) publish(key string, m *natsgo.Msg) (*jetstream.PubAck, error) {
	if want := m.Header.Get(jetstream.ExpectedLastSubjSeqHeader); want != "" {
		var cur uint64
		if e, ok := f.keys[key]; ok {
			cur = e.rev
		}
		if want != strconv.FormatUint(cur, 10) {
			return nil, &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence}
		}
	}
	op := jetstream.KeyValuePut
	if m.Header.Get("KV-Operation") == "PURGE" {
		op = jetstream.KeyValuePurge
	}
	return &jetstream.PubAck{Sequence: f.put(key, m.Data, op, m.Header.Get(jetstream.MsgTTLHeader))}, nil
}

type fakeWatcher struct{ ch chan jetstream.KeyValueEntry }

func (w *fakeWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.ch }
func (w *fakeWatcher) Stop() error                             { return nil }

func (f *fakeKV) WatchAll(_ context.Context, _ ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	f.js.mu.Lock()
	defer f.js.mu.Unlock()
	if f.failW != nil {
		return nil, f.failW
	}
	ch := make(chan jetstream.KeyValueEntry, 64)
	for _, e := range f.keys {
		ch <- e
	}
	ch <- nil
	if f.closeW {
		close(ch)
	} else {
		f.watchers = append(f.watchers, ch)
	}
	return &fakeWatcher{ch: ch}, nil
}

func TestEncodeKey(t *testing.T) {
	for _, key := range []string{"alice", "a-b_c", "", "login:1.2.3.4@17", "用户", "a.b"} {
		enc := encodeKey(key)
		if strings.ContainsAny(enc, ".*> ") {
			t.Errorf("encodeKey(%q) = %q, not a subject token", key, enc)
		}
		if dec, ok := decodeKey(enc); !ok || dec != key {
			t.Errorf("decodeKey(encodeKey(%q)) = %q, %t", key, dec, ok)
		}
	}
	if _, ok := decodeKey("=!!"); ok {
		t.Error("decodeKey accepted invalid base64")
	}
}

func TestNewCounterStore(t *testing.T) {
	ctx := t.Context()
	if _, err := NewCounterStore(ctx, CounterConfig{MaxWindow: time.Second}); err == nil {
		t.Error("a store without JetStream was created")
	}
	js := newFakeJS()
	if _, err := NewCounterStore(ctx, CounterConfig{JetStream: js}); err == nil {
		t.Error("a store without MaxWindow was created")
	}
	if _, err := NewCounterStore(ctx, CounterConfig{JetStream: js, MaxWindow: time.Minute, Memory: true}); err != nil {
		t.Fatal(err)
	}
	cfg := js.streamCfg
	if cfg.Name != "resil_counters" || cfg.Subjects[0] != "resil_counters.>" || !cfg.AllowMsgCounter || !cfg.AllowDirect ||
		cfg.MaxMsgsPerSubject != 1 || cfg.MaxAge != 2*time.Minute+time.Second || cfg.Storage != jetstream.MemoryStorage ||
		cfg.Replicas != 1 || cfg.Discard != jetstream.DiscardOld {
		t.Fatalf("stream config = %+v", cfg)
	}
	js.failStream = errors.New("no counters")
	if _, err := NewCounterStore(ctx, CounterConfig{JetStream: js, MaxWindow: time.Minute}); !errors.Is(err, js.failStream) ||
		!strings.Contains(err.Error(), "2.12") {
		t.Fatalf("NewCounterStore = %v", err)
	}
}

func newCounters(t *testing.T) (*CounterStore, *fakeJS) {
	t.Helper()
	js := newFakeJS()
	s, err := NewCounterStore(t.Context(), CounterConfig{JetStream: js, MaxWindow: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	return s, js
}

func TestCounterStore(t *testing.T) {
	s, js := newCounters(t)
	ctx := t.Context()
	if n, err := s.Add(ctx, "send:alice@1", 2, time.Minute); n != 2 || err != nil {
		t.Fatalf("Add = %d, %v", n, err)
	}
	if n, err := s.Add(ctx, "send:alice@1", 3, time.Minute); n != 5 || err != nil {
		t.Fatalf("Add = %d, %v", n, err)
	}
	if _, ok := js.counters["resil_counters."+encodeKey("send:alice@1")]; !ok {
		t.Fatalf("counter subjects = %v", js.counters)
	}
	if n, err := s.Load(ctx, "send:alice@1"); n != 5 || err != nil {
		t.Fatalf("Load = %d, %v", n, err)
	}
	if n, err := s.Load(ctx, "missing"); n != 0 || err != nil {
		t.Fatalf("Load of a missing counter = %d, %v", n, err)
	}
	if _, err := s.Add(ctx, "k", 1, 3*time.Minute); err == nil || !strings.Contains(err.Error(), "MaxWindow") {
		t.Fatalf("Add with a ttl beyond the stream's age = %v", err)
	}
	js.badAck = true
	if _, err := s.Add(ctx, "k", 1, time.Minute); err == nil || !strings.Contains(err.Error(), "2.12") {
		t.Fatalf("Add without a total = %v", err)
	}
	js.failPub = errors.New("down")
	if _, err := s.Add(ctx, "k", 1, time.Minute); !errors.Is(err, js.failPub) {
		t.Fatalf("Add while down = %v", err)
	}
	st := s.stream.(*fakeStream)
	st.rawData = []byte("{")
	if _, err := s.Load(ctx, "k"); err == nil {
		t.Fatal("Load of a broken counter succeeded")
	}
	st.rawData = []byte(`{"val":"x"}`)
	if _, err := s.Load(ctx, "k"); err == nil {
		t.Fatal("Load of a non-numeric counter succeeded")
	}
	st.failGet = errors.New("down")
	if _, err := s.Load(ctx, "k"); !errors.Is(err, st.failGet) {
		t.Fatalf("Load while down = %v", err)
	}
}

func TestCounterStoreWithSharedLimiter(t *testing.T) {
	s, _ := newCounters(t)
	cfg := resil.SharedLimiterConfig{Limit: 5, Window: time.Minute}
	a, _ := resil.NewSharedLimiter(s, "send", cfg)
	b, _ := resil.NewSharedLimiter(s, "send", cfg)
	admitted := 0
	for i := range 10 {
		l := a
		if i%2 == 1 {
			l = b
		}
		if l.Allow(t.Context(), "alice") {
			admitted++
		}
	}
	// A run that straddles a minute boundary may admit up to the limit
	// again in the next window.
	if admitted < 5 || admitted > 10 {
		t.Fatalf("two processes admitted %d calls, want 5", admitted)
	}
}

func TestNewBanStore(t *testing.T) {
	ctx := t.Context()
	if _, err := NewBanStore(ctx, BanConfig{}); err == nil {
		t.Error("a store without JetStream was created")
	}
	js := newFakeJS()
	if _, err := NewBanStore(ctx, BanConfig{JetStream: js}); err != nil {
		t.Fatal(err)
	}
	if cfg := js.kv.cfg; cfg.Bucket != "resil_bans" || cfg.History != 1 || cfg.Replicas != 1 || cfg.LimitMarkerTTL != 15*time.Minute {
		t.Fatalf("bucket config = %+v", cfg)
	}
	js.kv.failNew = errors.New("old server")
	if _, err := NewBanStore(ctx, BanConfig{JetStream: js}); !errors.Is(err, js.kv.failNew) || !strings.Contains(err.Error(), "2.11") {
		t.Fatalf("NewBanStore = %v", err)
	}
}

func newBans(t *testing.T) (*BanStore, *fakeJS) {
	t.Helper()
	js := newFakeJS()
	s, err := NewBanStore(t.Context(), BanConfig{JetStream: js})
	if err != nil {
		t.Fatal(err)
	}
	return s, js
}

func TestBanStore(t *testing.T) {
	s, js := newBans(t)
	ctx := t.Context()
	until := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	rec := resil.BanRecord{Level: 1, Until: until}

	if got, rev, err := s.Load(ctx, "chat:mallory"); rev != 0 || err != nil || got.Level != 0 {
		t.Fatalf("Load of a missing record = %+v, %d, %v", got, rev, err)
	}
	rev, err := s.Store(ctx, "chat:mallory", rec, 0, 1500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Store(ctx, "chat:mallory", rec, 0, time.Minute); !errors.Is(err, resil.ErrStoreConflict) {
		t.Fatalf("a second create = %v", err)
	}
	got, gotRev, err := s.Load(ctx, "chat:mallory")
	if err != nil || gotRev != rev || got.Level != 1 || !got.Until.Equal(until) {
		t.Fatalf("Load = %+v, %d, %v", got, gotRev, err)
	}
	rec.Level = 2
	rev2, err := s.Store(ctx, "chat:mallory", rec, rev, 1500*time.Millisecond)
	if err != nil || rev2 <= rev {
		t.Fatalf("Store = %d, %v", rev2, err)
	}
	if ttl := js.kv.keys[encodeKey("chat:mallory")].ttl; ttl != "2s" {
		t.Fatalf("the TTL header is %q, want whole seconds rounded up", ttl)
	}
	if _, err := s.Store(ctx, "chat:mallory", rec, rev, time.Minute); !errors.Is(err, resil.ErrStoreConflict) {
		t.Fatalf("Store at a stale revision = %v", err)
	}
	drev, err := s.Delete(ctx, "chat:mallory")
	if err != nil || drev <= rev2 {
		t.Fatalf("Delete = %d, %v", drev, err)
	}
	if e := js.kv.keys[encodeKey("chat:mallory")]; e.op != jetstream.KeyValuePurge || e.ttl != "15m0s" {
		t.Fatalf("the purge = %+v", e)
	}
	if _, rev, _ := s.Load(ctx, "chat:mallory"); rev != 0 {
		t.Fatal("a deleted record was loaded")
	}

	js.kv.keys["broken"] = &fakeEntry{key: "broken", value: []byte("{"), rev: 99, op: jetstream.KeyValuePut}
	if got, rev, err := s.Load(ctx, "broken"); err != nil || rev != 99 || got.Level != 0 {
		t.Fatalf("Load of an unreadable record = %+v, %d, %v", got, rev, err)
	}
	js.kv.failGet = errors.New("down")
	if _, _, err := s.Load(ctx, "k"); !errors.Is(err, js.kv.failGet) {
		t.Fatalf("Load while down = %v", err)
	}
	js.failPub = errors.New("down")
	if _, err := s.Store(ctx, "k", rec, 0, time.Second); !errors.Is(err, js.failPub) || errors.Is(err, resil.ErrStoreConflict) {
		t.Fatalf("Store while down = %v", err)
	}
	if _, err := s.Delete(ctx, "k"); !errors.Is(err, js.failPub) {
		t.Fatalf("Delete while down = %v", err)
	}
}

func TestBanStoreWatch(t *testing.T) {
	s, js := newBans(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	until := time.Now().Add(time.Hour)
	data, _ := json.Marshal(resil.BanRecord{Level: 1, Until: until})
	js.kv.keys[encodeKey("a:early")] = &fakeEntry{key: encodeKey("a:early"), value: data, rev: 1, op: jetstream.KeyValuePut}
	js.kv.keys["=!!"] = &fakeEntry{key: "=!!", value: data, rev: 2, op: jetstream.KeyValuePut}
	js.kv.rev = 2

	type event struct {
		key   string
		until time.Time
		rev   uint64
	}
	events := make(chan event, 16)
	readyCh := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- s.Watch(ctx, func() { close(readyCh) }, func(key string, rec resil.BanRecord, rev uint64) {
			events <- event{key, rec.Until, rev}
		})
	}()
	<-readyCh
	if e := <-events; e.key != "a:early" || !e.until.Equal(until) || e.rev != 1 {
		t.Fatalf("first event = %+v", e)
	}
	rev, err := s.Store(ctx, "a:late", resil.BanRecord{Until: until}, 0, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if e := <-events; e.key != "a:late" || e.rev != rev {
		t.Fatalf("event = %+v", e)
	}
	js.mu.Lock()
	js.kv.put(encodeKey("a:junk"), []byte("{"), jetstream.KeyValuePut, "")
	js.mu.Unlock()
	if e := <-events; e.key != "a:junk" || !e.until.IsZero() {
		t.Fatalf("an unreadable record's event = %+v", e)
	}
	if _, err := s.Delete(ctx, "a:late"); err != nil {
		t.Fatal(err)
	}
	if e := <-events; e.key != "a:late" || !e.until.IsZero() {
		t.Fatalf("a deletion's event = %+v", e)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch = %v", err)
	}

	js.kv.closeW = true
	if err := s.Watch(t.Context(), func() {}, func(string, resil.BanRecord, uint64) {}); err == nil || !strings.Contains(err.Error(), "ended") {
		t.Fatalf("Watch whose watcher closed = %v", err)
	}
	closedCtx, stop := context.WithCancel(t.Context())
	stop()
	js.kv.closeW = true
	if err := s.Watch(closedCtx, func() {}, func(string, resil.BanRecord, uint64) {}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Watch with an ended context = %v", err)
	}
	js.kv.failW = errors.New("down")
	if err := s.Watch(t.Context(), func() {}, func(string, resil.BanRecord, uint64) {}); !errors.Is(err, js.kv.failW) {
		t.Fatalf("Watch while down = %v", err)
	}
}

func TestBanStoreWithBans(t *testing.T) {
	s, _ := newBans(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	a, _ := resil.NewBans(s, "chat", resil.BanConfig{Threshold: 2})
	b, _ := resil.NewBans(s, "chat", resil.BanConfig{Threshold: 2, CacheTTL: time.Hour})
	go b.Watch(ctx)
	b.Banned(ctx, "mallory")

	for range 2 {
		if _, err := a.Violation(ctx, "mallory"); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if d, ok := b.Banned(ctx, "mallory"); ok && d > 59*time.Second {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a ban recorded by another process was not seen through the watch")
		}
		time.Sleep(time.Millisecond)
	}
	if err := a.Unban(ctx, "mallory"); err != nil {
		t.Fatal(err)
	}
	for {
		if _, ok := b.Banned(ctx, "mallory"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("an Unban by another process was not seen through the watch")
		}
		time.Sleep(time.Millisecond)
	}
}
