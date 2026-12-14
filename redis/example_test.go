package redis_test

import (
	"context"
	"log"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/resil/redis"
	goredis "github.com/redis/go-redis/v9"
)

func ExampleNewCounterStore() {
	client := goredis.NewClient(&goredis.Options{Addr: "localhost:6379", ContextTimeoutEnabled: true})
	defer func() { _ = client.Close() }()
	store, err := redis.NewCounterStore(redis.CounterConfig{Client: client})
	if err != nil {
		log.Print(err)
		return
	}
	signIns, err := resil.NewSharedLimiter(store, "sign-in", resil.SharedLimiterConfig{Limit: 5, Window: time.Minute})
	if err != nil {
		log.Print(err)
		return
	}
	if !signIns.Allow(context.Background(), "192.0.2.7") {
		log.Print("too many attempts")
	}
}

func ExampleOpen() {
	// Config is usually a section of the program's configuration file.
	store, err := redis.Open(redis.Config{URL: "redis://localhost:6379/0", Prefix: "auth:"})
	if err != nil {
		log.Print(err)
		return
	}
	defer func() { _ = store.Close() }()
	signIns, err := resil.NewSharedLimiter(store, "sign-in", resil.SharedLimiterConfig{Limit: 5, Window: time.Minute})
	if err != nil {
		log.Print(err)
		return
	}
	if !signIns.Allow(context.Background(), "192.0.2.7") {
		log.Print("too many attempts")
	}
}
