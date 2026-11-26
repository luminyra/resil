package resil_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/resil"
)

func Example() {
	breaker, err := resil.NewBreaker(resil.BreakerConfig{Failures: 3, Cooldown: 10 * time.Second})
	if err != nil {
		panic(err)
	}
	retry := resil.Retry{Attempts: 3, Delay: time.Millisecond}

	calls := 0
	fetch := func(ctx context.Context) (string, error) {
		calls++
		if calls < 3 {
			return "", errors.New("connection reset")
		}
		return "alice", nil
	}

	name, err := retry.Get(context.Background(), func(ctx context.Context) (string, error) {
		return breaker.Get(ctx, func(ctx context.Context) (string, error) {
			return resil.Timeout(time.Second).Get(ctx, fetch)
		})
	})
	fmt.Println(name, err, calls)
	// Output: alice <nil> 3
}

func ExampleRetry() {
	attempt := 0
	err := resil.Retry{Attempts: 4, Delay: time.Millisecond}.Do(context.Background(), func(context.Context) error {
		attempt++
		fmt.Println("attempt", attempt)
		if attempt < 3 {
			return errors.New("unavailable")
		}
		return nil
	})
	fmt.Println(err)
	// Output:
	// attempt 1
	// attempt 2
	// attempt 3
	// <nil>
}

func ExampleStop() {
	errNotFound := errors.New("not found")
	attempts := 0
	err := resil.Retry{}.Do(context.Background(), func(context.Context) error {
		attempts++
		return resil.Stop(errNotFound) // retrying cannot help
	})
	fmt.Println(attempts, err, errors.Is(err, errNotFound))
	// Output: 1 not found true
}

func ExampleBreaker() {
	breaker, _ := resil.NewBreaker(resil.BreakerConfig{
		Failures: 2,
		OnStateChange: func(from, to resil.State) {
			fmt.Println("breaker:", from, "→", to)
		},
	})
	down := func(context.Context) error { return errors.New("connection refused") }

	for range 3 {
		err := breaker.Do(context.Background(), down)
		fmt.Println(err)
	}
	// Output:
	// connection refused
	// breaker: closed → open
	// connection refused
	// resil: breaker is open
}

func ExampleTimeout() {
	slow := func(ctx context.Context) error {
		select {
		case <-time.After(time.Second):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err := resil.Timeout(10*time.Millisecond).Do(context.Background(), slow)
	fmt.Println(errors.Is(err, resil.ErrTimeout))
	// Output: true
}
