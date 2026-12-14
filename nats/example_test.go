package nats_test

import (
	"context"
	"log"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/resil/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Limit message sends per user across every node, and ban users who keep
// sending past the limit.
func Example() {
	ctx := context.Background()
	conn, err := natsgo.Connect(natsgo.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}

	counters, err := nats.NewCounterStore(ctx, nats.CounterConfig{JetStream: js, MaxWindow: time.Second, Memory: true})
	if err != nil {
		log.Fatal(err)
	}
	sends, err := resil.NewSharedLimiter(counters, "send", resil.SharedLimiterConfig{
		Limit: 20, // 20 messages a second per user, across all nodes
		Batch: 5,  // book 5 at a time: a fifth of the round trips
	})
	if err != nil {
		log.Fatal(err)
	}

	store, err := nats.NewBanStore(ctx, nats.BanConfig{JetStream: js})
	if err != nil {
		log.Fatal(err)
	}
	bans, err := resil.NewBans(store, "send", resil.BanConfig{Threshold: 10, Window: time.Minute})
	if err != nil {
		log.Fatal(err)
	}
	go bans.Watch(ctx) // keep every active ban in the process

	send := func(user, text string) error {
		return bans.Do(ctx, user, func(ctx context.Context) error {
			if !sends.Allow(ctx, user) {
				bans.Violation(ctx, user)
				return resil.ErrLimited
			}
			log.Printf("%s: %s", user, text)
			return nil
		})
	}
	_ = send("alice", "hello")
}
