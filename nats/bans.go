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

// BanConfig selects the bucket of a BanStore.
type BanConfig struct {
	// JetStream is the application's JetStream context. Required.
	JetStream jetstream.JetStream `json:"-"`

	// Bucket names the key-value bucket, which NewBanStore creates or
	// updates. Empty selects resil_bans.
	Bucket string `json:"bucket" env:"NATS_BANS_BUCKET" default:"resil_bans"`

	// Replicas is the bucket's replication factor. Zero selects one.
	Replicas int `json:"replicas" env:"NATS_BANS_REPLICAS" default:"1"`

	// MarkerTTL is how long the bucket keeps the marker of a record that
	// lapsed or was removed, for watchers that reconnect. Zero selects 15
	// minutes.
	MarkerTTL time.Duration `json:"marker_ttl" env:"NATS_BANS_MARKER_TTL" default:"15m"`
}

// BanStore is a resil.BanStore and resil.BanWatcher on a JetStream
// key-value bucket. Each key's record is one JSON value; writes compare the
// key's revision, and every write sets the key's TTL, so that the server
// deletes a record once its bans are forgiven. It needs NATS Server 2.11
// or later. It is safe for concurrent use.
type BanStore struct {
	kv        jetstream.KeyValue
	js        jetstream.JetStream
	prefix    string // subject of a key without the key
	markerTTL time.Duration
}

var (
	_ resil.BanStore   = (*BanStore)(nil)
	_ resil.BanWatcher = (*BanStore)(nil)
)

// NewBanStore creates or updates the bucket and returns a BanStore on it.
func NewBanStore(ctx context.Context, cfg BanConfig) (*BanStore, error) {
	if cfg.JetStream == nil {
		return nil, errors.New("resil/nats: JetStream is required")
	}
	if cfg.Bucket == "" {
		cfg.Bucket = "resil_bans"
	}
	if cfg.Replicas <= 0 {
		cfg.Replicas = 1
	}
	if cfg.MarkerTTL <= 0 {
		cfg.MarkerTTL = 15 * time.Minute
	}
	kv, err := cfg.JetStream.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:         cfg.Bucket,
		Description:    "resil bans: key -> violations, ladder level, ban end",
		History:        1,
		Replicas:       cfg.Replicas,
		LimitMarkerTTL: cfg.MarkerTTL,
	})
	if err != nil {
		return nil, fmt.Errorf("resil/nats: ban bucket %s (needs NATS Server 2.11 or later): %w", cfg.Bucket, err)
	}
	return &BanStore{kv: kv, js: cfg.JetStream, prefix: "$KV." + cfg.Bucket + ".", markerTTL: cfg.MarkerTTL}, nil
}

// Load reads key's record and revision.
func (s *BanStore) Load(ctx context.Context, key string) (resil.BanRecord, uint64, error) {
	e, err := s.kv.Get(ctx, encodeKey(key))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return resil.BanRecord{}, 0, nil
	}
	if err != nil {
		return resil.BanRecord{}, 0, err
	}
	var rec resil.BanRecord
	if json.Unmarshal(e.Value(), &rec) != nil {
		rec = resil.BanRecord{} // an unreadable record is overwritten
	}
	return rec, e.Revision(), nil
}

// Store writes key's record if its revision is still rev, with a TTL of
// ttl rounded up to whole seconds.
func (s *BanStore) Store(ctx context.Context, key string, rec resil.BanRecord, rev uint64, ttl time.Duration) (uint64, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return 0, err
	}
	ttl = max((ttl + time.Second - 1).Truncate(time.Second), time.Second)
	k := encodeKey(key)
	if rev == 0 {
		// Create also replaces the marker of a lapsed or removed key.
		rev, err = s.kv.Create(ctx, k, data, jetstream.KeyTTL(ttl))
	} else {
		msg := natsgo.NewMsg(s.prefix + k)
		msg.Data = data
		msg.Header.Set(jetstream.MsgTTLHeader, ttl.String())
		msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(rev, 10))
		var ack *jetstream.PubAck
		if ack, err = s.js.PublishMsg(ctx, msg); err == nil {
			rev = ack.Sequence
		}
	}
	if err != nil {
		if conflict(err) {
			return 0, fmt.Errorf("%w: %w", resil.ErrStoreConflict, err)
		}
		return 0, err
	}
	return rev, nil
}

// Delete purges key, leaving a marker that lapses after MarkerTTL, and
// returns the purge's revision.
func (s *BanStore) Delete(ctx context.Context, key string) (uint64, error) {
	msg := natsgo.NewMsg(s.prefix + encodeKey(key))
	msg.Header.Set("KV-Operation", "PURGE")
	msg.Header.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)
	msg.Header.Set(jetstream.MsgTTLHeader, s.markerTTL.String())
	ack, err := s.js.PublishMsg(ctx, msg)
	if err != nil {
		return 0, err
	}
	return ack.Sequence, nil
}

// Watch reports every record, then ready, then every change, until ctx
// ends or the watch fails.
func (s *BanStore) Watch(ctx context.Context, ready func(), fn func(key string, rec resil.BanRecord, rev uint64)) error {
	w, err := s.kv.WatchAll(ctx)
	if err != nil {
		return err
	}
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case e, ok := <-w.Updates():
			if !ok {
				if ctx.Err() != nil {
					return context.Cause(ctx)
				}
				return errors.New("resil/nats: ban watch ended")
			}
			if e == nil {
				ready() // the current records have been delivered
				continue
			}
			key, ok := decodeKey(e.Key())
			if !ok {
				continue
			}
			var rec resil.BanRecord
			if e.Operation() == jetstream.KeyValuePut && json.Unmarshal(e.Value(), &rec) != nil {
				rec = resil.BanRecord{}
			}
			fn(key, rec, e.Revision())
		}
	}
}
