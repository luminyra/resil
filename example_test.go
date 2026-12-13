package resil_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/luminyra/resil"
)

func Example() {
	type Quote struct{ Price float64 }

	// The shipment service hangs on the first call, fails on the second and answers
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
			fmt.Printf("attempt %d timed out: %v\n", attempt, errors.Is(err, resil.ErrTimeout))
		},
	}
	timeout := resil.Timeout(100 * time.Millisecond)

	quote, err := retry.Get(context.Background(), func(ctx context.Context) (Quote, error) {
		return breaker.Get(ctx, func(ctx context.Context) (Quote, error) {
			return timeout.Get(ctx, fetchQuote)
		})
	})
	fmt.Printf("shipping quote=%+v err=%v breaker=%s\n", quote, err, breaker.State())

	// Output:
	// attempt 1 timed out: true
	// attempt 2 timed out: false
	// shipping quote={Price:101.5} err=<nil> breaker=closed
}

func ExampleBulkhead() {
	bulkhead, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		panic(err)
	}
	inside := make(chan struct{})
	done := make(chan struct{})
	go bulkhead.Do(context.Background(), func(context.Context) error {
		close(inside)
		<-done // a slow call holds the only slot
		return nil
	})
	<-inside

	err = bulkhead.Do(context.Background(), func(context.Context) error { return nil })
	fmt.Println(err, errors.Is(err, resil.ErrRejected))
	close(done)
	// Output: resil: bulkhead is full true
}

func ExampleHedge() {
	var calls atomic.Int32 // calls run concurrently
	fetch := func(ctx context.Context) (string, error) {
		if calls.Add(1) == 1 { // The slower inventory replica waits for cancellation.
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "SKU-TEA in stock", nil
	}
	answer, err := resil.Hedge{Delay: 10 * time.Millisecond}.Get(context.Background(), fetch)
	fmt.Println(answer, err)
	// Output: SKU-TEA in stock <nil>
}

func ExampleRetry() {
	retry := resil.Retry{
		Attempts: 4, Delay: time.Millisecond, Jitter: 0.2,
		OnRetry: func(attempt int, err error, _ time.Duration) {
			fmt.Println("retry order lookup after attempt", attempt, err)
		},
	}
	attempts := 0
	order, err := retry.Get(context.Background(), func(context.Context) (string, error) {
		attempts++
		if attempts < 3 {
			return "", errors.New("503 service unavailable")
		}
		return "order 42: 3 items", nil
	})
	fmt.Println(order, err)
	// Output:
	// retry order lookup after attempt 1 503 service unavailable
	// retry order lookup after attempt 2 503 service unavailable
	// order 42: 3 items <nil>
}

func ExampleStop() {
	errNotFound := errors.New("order not found")
	attempts := 0
	err := resil.Retry{}.Do(context.Background(), func(context.Context) error {
		attempts++
		return resil.Stop(errNotFound) // retrying cannot help
	})
	fmt.Println(attempts, err, errors.Is(err, errNotFound))
	// Output: 1 order not found true
}

func ExampleBreaker() {
	breaker, _ := resil.NewBreaker(resil.BreakerConfig{
		Failures: 2,
		OnStateChange: func(from, to resil.State) {
			fmt.Println("breaker:", from, "→", to)
		},
	})
	down := func(context.Context) error { return errors.New("payments: connection refused") }

	for range 3 {
		err := breaker.Do(context.Background(), down)
		fmt.Println(err)
	}
	// Output:
	// payments: connection refused
	// breaker: closed → open
	// payments: connection refused
	// resil: breaker is open
}

func ExampleLimiter() {
	// The payment gateway allows 2 calls a minute, in bursts of up to 3.
	limiter, err := resil.NewLimiter(resil.LimiterConfig{Rate: 2, Per: time.Minute, Burst: 3})
	if err != nil {
		panic(err)
	}
	charge := func(context.Context) error { return nil }
	for i := 1; i <= 4; i++ {
		err := limiter.Do(context.Background(), charge)
		fmt.Println(i, err, errors.Is(err, resil.ErrRejected))
	}
	// Output:
	// 1 <nil> false
	// 2 <nil> false
	// 3 <nil> false
	// 4 resil: rate limit exceeded true
}

func ExampleKeyedLimiter() {
	// Each client address may sign in twice in a row, then once a minute.
	perClient, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1, Per: time.Minute, Burst: 2}, 10_000)
	if err != nil {
		panic(err)
	}
	for _, ip := range []string{"203.0.113.7", "203.0.113.7", "203.0.113.7", "198.51.100.4"} {
		fmt.Println(ip, perClient.Allow(ip))
	}
	// Output:
	// 203.0.113.7 true
	// 203.0.113.7 true
	// 203.0.113.7 false
	// 198.51.100.4 true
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

func ExampleBreaker_recovery() {
	const cooldown = 10 * time.Millisecond
	breaker, err := resil.NewBreaker(resil.BreakerConfig{
		Failures: 1, Cooldown: cooldown,
		OnStateChange: func(from, to resil.State) { fmt.Println(from, "→", to) },
	})
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	fmt.Println(breaker.Do(ctx, func(context.Context) error { return errors.New("payments unavailable") }))
	time.Sleep(cooldown)
	fmt.Println(breaker.Do(ctx, func(context.Context) error { return nil }))
	// Output:
	// closed → open
	// payments unavailable
	// open → half-open
	// half-open → closed
	// <nil>
}
