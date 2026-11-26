// Command retry calls a flaky service with exponential backoff, logs every
// retry, and gives up at once on an error that retrying cannot fix.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/resil"
)

var errNotFound = errors.New("order not found")

// fetchOrder fails twice with a temporary error, then succeeds. It returns
// errNotFound, marked with resil.Stop, for unknown orders.
func fetchOrder(calls *int) func(ctx context.Context, id int) (string, error) {
	return func(ctx context.Context, id int) (string, error) {
		*calls++
		if id != 42 {
			return "", resil.Stop(errNotFound)
		}
		if *calls < 3 {
			return "", errors.New("503 service unavailable")
		}
		return "order 42: 3 items", nil
	}
}

func main() {
	ctx := context.Background()

	// region: retry
	retry := resil.Retry{
		Attempts: 5,
		Delay:    50 * time.Millisecond,
		MaxDelay: time.Second,
		Jitter:   0.2,
		OnRetry: func(attempt int, err error, wait time.Duration) {
			fmt.Printf("attempt %d failed (%v), retrying in about %s\n", attempt, err, wait.Round(10*time.Millisecond))
		},
	}

	for _, id := range []int{42, 7} {
		calls := 0
		fetch := fetchOrder(&calls)
		order, err := retry.Get(ctx, func(ctx context.Context) (string, error) {
			return fetch(ctx, id)
		})
		fmt.Printf("order %d: %q, err=%v, calls=%d\n", id, order, err, calls)
	}
	// endregion
}
