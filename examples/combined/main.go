// Command combined protects calls to a slow, unreliable service with a retry
// around a circuit breaker around a per-attempt timeout.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/resil"
)

type Quote struct{ Price float64 }

func main() {
	// The service hangs on the first call, fails on the second and answers
	// on the third.
	calls := 0
	fetchQuote := func(ctx context.Context) (Quote, error) {
		calls++
		switch calls {
		case 1:
			<-ctx.Done() // hangs until the timeout
			return Quote{}, ctx.Err()
		case 2:
			return Quote{}, errors.New("502 bad gateway")
		default:
			return Quote{Price: 101.5}, nil
		}
	}

	// region: combined
	breaker, err := resil.NewBreaker(resil.BreakerConfig{
		FailureRate: 0.5,              // open when half the calls fail...
		Window:      time.Minute,      // ...over the last minute...
		MinRequests: 20,               // ...once there are 20 of them
		Cooldown:    10 * time.Second, // then probe again after 10s
	})
	if err != nil {
		panic(err)
	}
	retry := resil.Retry{
		Attempts: 4,
		Delay:    20 * time.Millisecond,
		OnRetry: func(attempt int, err error, _ time.Duration) {
			fmt.Printf("attempt %d: %v (timeout: %v)\n", attempt, err, errors.Is(err, resil.ErrTimeout))
		},
	}
	timeout := resil.Timeout(100 * time.Millisecond)

	quote, err := retry.Get(context.Background(), func(ctx context.Context) (Quote, error) {
		return breaker.Get(ctx, func(ctx context.Context) (Quote, error) {
			return timeout.Get(ctx, fetchQuote)
		})
	})
	fmt.Printf("quote=%+v err=%v breaker=%s\n", quote, err, breaker.State())
	// endregion
}
