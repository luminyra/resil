// Package nats keeps the state of resil's shared limits and bans in NATS
// JetStream, so that they hold across every process connected to the same
// NATS system, without Redis.
//
// [CounterStore] is a resil.CounterStore for resil.SharedLimiter on a
// JetStream counter stream (AllowMsgCounter, NATS Server 2.12 or later):
// each add is one publish with a Nats-Incr header, which the server applies
// atomically and answers with the new total, so a call costs one round trip
// and concurrent processes never conflict.
//
// [BanStore] is a resil.BanStore and resil.BanWatcher for resil.Bans on a
// JetStream key-value bucket with per-key TTLs (NATS Server 2.11 or
// later): writes compare the key's revision, records lapse on their own
// once every ban is forgiven, and resil.Bans.Watch keeps every active ban in
// the process through a key watcher.
//
// Both need NATS Server 2.12 or later when used together.
package nats

import (
	"encoding/base64"
	"errors"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
)

// encodeKey maps a key to a valid subject token and key-value key: keys of
// letters, digits, '-' and '_' stay as they are, others become '=' and
// their unpadded base64url.
func encodeKey(key string) string {
	if key != "" && !strings.ContainsFunc(key, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
	}) {
		return key
	}
	return "=" + base64.RawURLEncoding.EncodeToString([]byte(key))
}

func decodeKey(key string) (string, bool) {
	if rest, ok := strings.CutPrefix(key, "="); ok {
		b, err := base64.RawURLEncoding.DecodeString(rest)
		return string(b), err == nil
	}
	return key, true
}

// conflict reports a compare-and-set that lost to another writer.
func conflict(err error) bool {
	if errors.Is(err, jetstream.ErrKeyExists) || errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		return true
	}
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && (api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}
