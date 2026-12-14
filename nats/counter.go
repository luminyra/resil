package nats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/luminyra/resil"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// incrHeader is the header of a counter increment, NATS Server 2.12.
const incrHeader = "Nats-Incr"

// CounterConfig selects the stream of a CounterStore.
type CounterConfig struct {
	// JetStream is the application's JetStream context. Required.
	JetStream jetstream.JetStream `json:"-"`

	// Stream names the counter stream, which NewCounterStore creates or
	// updates. Its subjects are the stream's name followed by a dot and a
	// key. Empty selects resil_counters.
	Stream string `json:"stream" env:"NATS_COUNTERS_STREAM" default:"resil_counters"`

	// MaxWindow is the longest Window of the limiters that use the store.
	// Required. A SharedLimiter reads each window's counter during the
	// next window, so the stream keeps counters for twice MaxWindow, plus a
	// second, and drops them after that. A window longer than MaxWindow
	// gets an error from Add. Give limits with very different windows,
	// such as one second and fifteen minutes, stores of their own, since
	// every window of every key is a subject of its own until it ages out.
	MaxWindow time.Duration `json:"max_window" env:"NATS_COUNTERS_MAX_WINDOW"`

	// Replicas is the stream's replication factor. Zero selects one.
	Replicas int `json:"replicas" env:"NATS_COUNTERS_REPLICAS" default:"1"`

	// Memory keeps the counters in the server's memory rather than on
	// disk: faster, but a restarted server starts every limit afresh.
	Memory bool `json:"memory" env:"NATS_COUNTERS_MEMORY"`
}

// CounterStore is a resil.CounterStore on a JetStream counter stream. It
// keeps each counter as one subject, with only its latest message, and
// drops counters older than twice MaxWindow by the stream's age limit. It
// needs NATS Server 2.12 or later. It is safe for concurrent use.
type CounterStore struct {
	js     jetstream.JetStream
	stream jetstream.Stream
	prefix string        // of every subject
	maxTTL time.Duration // the longest ttl the stream keeps
}

var _ resil.CounterStore = (*CounterStore)(nil)

// NewCounterStore creates or updates the counter stream and returns a
// CounterStore on it.
func NewCounterStore(ctx context.Context, cfg CounterConfig) (*CounterStore, error) {
	if cfg.JetStream == nil {
		return nil, errors.New("resil/nats: JetStream is required")
	}
	if cfg.MaxWindow <= 0 {
		return nil, errors.New("resil/nats: MaxWindow is required: the longest window of the limiters that use the store")
	}
	if cfg.Stream == "" {
		cfg.Stream = "resil_counters"
	}
	if cfg.Replicas <= 0 {
		cfg.Replicas = 1
	}
	storage := jetstream.FileStorage
	if cfg.Memory {
		storage = jetstream.MemoryStorage
	}
	maxTTL := 2 * cfg.MaxWindow
	stream, err := cfg.JetStream.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:              cfg.Stream,
		Description:       "resil shared rate limit counters: one subject per key and window",
		Subjects:          []string{cfg.Stream + ".>"},
		Retention:         jetstream.LimitsPolicy,
		Discard:           jetstream.DiscardOld,
		MaxMsgsPerSubject: 1,
		MaxAge:            maxTTL + time.Second,
		Storage:           storage,
		Replicas:          cfg.Replicas,
		AllowDirect:       true,
		AllowMsgCounter:   true,
	})
	if err != nil {
		return nil, fmt.Errorf("resil/nats: counter stream %s (needs NATS Server 2.12 or later): %w", cfg.Stream, err)
	}
	return &CounterStore{js: cfg.JetStream, stream: stream, prefix: cfg.Stream + ".", maxTTL: maxTTL}, nil
}

// Add adds n to key's counter with one publish and returns the new total.
func (s *CounterStore) Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	if ttl > s.maxTTL {
		return 0, fmt.Errorf("resil/nats: counter %q must be kept %s, longer than twice the store's MaxWindow", key, ttl)
	}
	msg := natsgo.NewMsg(s.prefix + encodeKey(key))
	msg.Header.Set(incrHeader, strconv.FormatInt(n, 10))
	ack, err := s.js.PublishMsg(ctx, msg)
	if err != nil {
		return 0, err
	}
	total, err := strconv.ParseInt(ack.Value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("resil/nats: counter %q: the server returned no total (needs NATS Server 2.12 or later): %q", key, ack.Value)
	}
	return total, nil
}

// Load reads key's counter, or zero, with a direct get of its subject's
// latest message.
func (s *CounterStore) Load(ctx context.Context, key string) (int64, error) {
	msg, err := s.stream.GetLastMsgForSubject(ctx, s.prefix+encodeKey(key))
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var v struct {
		Val string `json:"val"`
	}
	if err := json.Unmarshal(msg.Data, &v); err != nil {
		return 0, fmt.Errorf("resil/nats: counter %q: %w", key, err)
	}
	total, err := strconv.ParseInt(v.Val, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("resil/nats: counter %q: %w", key, err)
	}
	return total, nil
}
