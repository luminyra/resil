// Command breaker shows a circuit breaker opening while a dependency is down,
// failing fast during the cooldown, and closing again after a successful
// probe.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/resil"
)

func main() {
	ctx := context.Background()
	healthy := false
	payments := func(context.Context) error {
		if !healthy {
			return errors.New("payments: connection refused")
		}
		return nil
	}

	// region: breaker
	breaker, err := resil.NewBreaker(resil.BreakerConfig{
		Failures: 3,
		Cooldown: 200 * time.Millisecond,
		OnStateChange: func(from, to resil.State) {
			fmt.Printf("  breaker %s → %s\n", from, to)
		},
	})
	if err != nil {
		panic(err)
	}

	fmt.Println("payments is down:")
	for i := range 5 {
		err := breaker.Do(ctx, payments)
		fmt.Printf("call %d: %v\n", i+1, err)
	}

	fmt.Println("payments recovers; waiting for the cooldown...")
	healthy = true
	time.Sleep(200 * time.Millisecond)
	err = breaker.Do(ctx, payments) // the half-open probe
	fmt.Printf("probe: err=%v, state=%s\n", err, breaker.State())
	// endregion
}
