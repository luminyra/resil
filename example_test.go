package resil_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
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

func ExampleRetry_Wait() {
	// A watch reconnects forever, so it waits between attempts itself.
	retry := resil.Retry{Delay: time.Millisecond, MaxDelay: 10 * time.Millisecond}
	ctx := context.Background()
	failures := 0
	for {
		if failures < 2 { // the watch fails twice, then ends cleanly
			failures++
			fmt.Println("watch failed, attempt", failures)
			if !retry.Wait(ctx, failures) {
				return
			}
			continue
		}
		fmt.Println("watch ended")
		return
	}
	// Output:
	// watch failed, attempt 1
	// watch failed, attempt 2
	// watch ended
}

func ExampleParseRetryAfter() {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for _, header := range []string{"120", "Fri, 18 Dec 2026 12:00:30 GMT", "-5", ""} {
		wait, ok := resil.ParseRetryAfter(header, now)
		fmt.Printf("%q: %v %v\n", header, wait, ok)
	}
	// Output:
	// "120": 2m0s true
	// "Fri, 18 Dec 2026 12:00:30 GMT": 30s true
	// "-5": 0s false
	// "": 0s false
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

func ExampleRetryBudget() {
	// Retries may add 50% to the requests of the last ten seconds, with no
	// floor, so a dependency that fails every call sees 1.5 calls per
	// request instead of 4.
	budget, err := resil.NewRetryBudget(resil.RetryBudgetConfig{Ratio: 0.5, MinPerSecond: resil.NoMinRetries})
	if err != nil {
		panic(err)
	}
	retry := resil.Retry{Attempts: 4, Delay: time.Millisecond, Budget: budget}
	calls := 0
	for range 4 {
		_ = retry.Do(context.Background(), func(context.Context) error {
			calls++
			return errors.New("503 service unavailable")
		})
	}
	fmt.Println("calls for 4 requests:", calls)
	// Output: calls for 4 requests: 6
}

func ExampleAdaptiveLimiter() {
	limiter, err := resil.NewAdaptiveLimiter(resil.AdaptiveLimiterConfig{InitialLimit: 2})
	if err != nil {
		panic(err)
	}
	// Where there is no function to wrap, take a permit and release it
	// when the call ends.
	first, _ := limiter.Acquire()
	second, _ := limiter.Acquire()
	_, ok := limiter.Acquire()
	fmt.Println("third call admitted:", ok)
	first.Done()
	second.Done()

	err = limiter.Do(context.Background(), func(context.Context) error { return nil })
	fmt.Println(err, limiter.Inflight())
	// Output:
	// third call admitted: false
	// <nil> 0
}

func ExampleOutlierDetector() {
	detector, err := resil.NewOutlierDetector(resil.OutlierConfig[string]{
		ConsecutiveFailures: 3,
		MaxEjectedFraction:  0.5,
		OnEject: func(addr string, d time.Duration) {
			fmt.Println("ejected", addr, "for", d)
		},
	})
	if err != nil {
		panic(err)
	}
	for _, addr := range []string{"10.0.0.1:443", "10.0.0.2:443"} {
		detector.Add(addr)
	}
	for range 3 {
		detector.Failure("10.0.0.2:443") // connection refused
	}
	for _, addr := range []string{"10.0.0.1:443", "10.0.0.2:443"} {
		fmt.Println(addr, "ejected:", detector.Ejected(addr))
	}
	// Output:
	// ejected 10.0.0.2:443 for 30s
	// 10.0.0.1:443 ejected: false
	// 10.0.0.2:443 ejected: true
}

func ExamplePeakEWMA() {
	latency, err := resil.NewPeakEWMA(resil.PeakEWMAConfig{Decay: 10 * time.Second})
	if err != nil {
		panic(err)
	}
	latency.Observe(20 * time.Millisecond)
	latency.Observe(90 * time.Millisecond) // a slow call raises the average at once
	latency.Observe(20 * time.Millisecond) // fast calls bring it down over seconds
	fmt.Println(latency.Value().Round(time.Millisecond))
	// Output: 90ms
}

func ExampleShedder() {
	shedder, err := resil.NewShedder(resil.ShedderConfig{Threshold: 0.9})
	if err != nil {
		panic(err)
	}
	defer shedder.Close()
	// In an HTTP handler, answer 503 while the process is out of CPU.
	if !shedder.Allow() {
		fmt.Println("503 overloaded")
		return
	}
	fmt.Println("200 OK")
	// Output: 200 OK
}

func ExampleSharedLimiter() {
	// Every process uses the same store; in production, a NATS counter
	// stream from github.com/luminyra/resil/nats.
	store := resil.NewMemoryCounterStore()
	cfg := resil.SharedLimiterConfig{
		Limit:   3,               // three sign-in attempts...
		Window:  time.Hour,       // ...an hour per address, on all nodes together
		Failure: resil.FailLocal, // each node limits alone while the store is down
	}
	nodeA, err := resil.NewSharedLimiter(store, "login", cfg)
	if err != nil {
		panic(err)
	}
	nodeB, _ := resil.NewSharedLimiter(store, "login", cfg)

	ctx := context.Background()
	for i, node := range []*resil.SharedLimiter{nodeA, nodeB, nodeA, nodeB} {
		err := node.Do(ctx, "203.0.113.7", func(ctx context.Context) error { return nil })
		fmt.Printf("attempt %d: limited=%t\n", i+1, errors.Is(err, resil.ErrLimited))
	}
	// Output:
	// attempt 1: limited=false
	// attempt 2: limited=false
	// attempt 3: limited=false
	// attempt 4: limited=true
}

func ExampleBans() {
	bans, err := resil.NewBans(resil.NewMemoryBanStore(), "send", resil.BanConfig{
		Threshold: 3,           // three violations...
		Window:    time.Minute, // ...within a minute ban a user
		Ladder:    []time.Duration{time.Minute, 30 * time.Minute, time.Hour},
	})
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	for i := range 3 {
		d, _ := bans.Violation(ctx, "mallory") // such as a send rejected by a limiter
		fmt.Printf("violation %d: banned for %s\n", i+1, d.Round(time.Minute))
	}
	err = bans.Do(ctx, "mallory", func(ctx context.Context) error { return nil })
	fmt.Println(errors.Is(err, resil.ErrBanned))

	bans.Unban(ctx, "mallory")
	_, banned := bans.Banned(ctx, "mallory")
	fmt.Println("banned after Unban:", banned)
	// Output:
	// violation 1: banned for 0s
	// violation 2: banned for 0s
	// violation 3: banned for 1m0s
	// true
	// banned after Unban: false
}

// exampleCounterDB is a database/sql driver that runs the statements of a
// SQLCounterStore on a map, so the example needs no database server.
type exampleCounterDB struct {
	mu      sync.Mutex
	created bool
	rows    map[string]exampleCounter
}

type exampleCounter struct{ total, expires int64 }

func (d *exampleCounterDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *exampleCounterDB) Driver() driver.Driver                        { return nil }
func (d *exampleCounterDB) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not supported")
}
func (d *exampleCounterDB) Close() error { return nil }
func (d *exampleCounterDB) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions not supported")
}

func (d *exampleCounterDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if strings.HasPrefix(query, "CREATE TABLE IF NOT EXISTS ") {
		d.created = true
		return driver.RowsAffected(0), nil
	}
	if !d.created {
		return nil, errors.New("no such table: resil_counters")
	}
	if !strings.HasPrefix(query, "DELETE FROM ") {
		return nil, errors.New("unexpected statement: " + query)
	}
	now := args[0].Value.(int64)
	var n int64
	for key, c := range d.rows {
		if c.expires <= now {
			delete(d.rows, key)
			n++
		}
	}
	return driver.RowsAffected(n), nil
}

func (d *exampleCounterDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.created {
		return nil, errors.New("no such table: resil_counters")
	}
	switch {
	case strings.HasPrefix(query, "INSERT INTO ") && len(args) == 4: // Add
		key, n := args[0].Value.(string), args[1].Value.(int64)
		expires, now := args[2].Value.(int64), args[3].Value.(int64)
		c, ok := d.rows[key]
		if !ok || c.expires <= now { // an expired counter starts over
			c = exampleCounter{expires: expires}
		}
		c.total += n
		d.rows[key] = c
		return &counterRows{totals: []int64{c.total}}, nil
	case strings.HasPrefix(query, "SELECT total FROM ") && len(args) == 2: // Load
		key, now := args[0].Value.(string), args[1].Value.(int64)
		if c, ok := d.rows[key]; ok && c.expires > now {
			return &counterRows{totals: []int64{c.total}}, nil
		}
		return &counterRows{}, nil
	}
	return nil, errors.New("unexpected query: " + query)
}

type counterRows struct{ totals []int64 }

func (r *counterRows) Columns() []string { return []string{"total"} }
func (r *counterRows) Close() error      { return nil }
func (r *counterRows) Next(dest []driver.Value) error {
	if len(r.totals) == 0 {
		return io.EOF
	}
	dest[0], r.totals = r.totals[0], r.totals[1:]
	return nil
}

// A rate limit kept in a database table, for a service that already shares a
// database. The example runs the store on an in-memory stand-in for the driver.
func ExampleNewSQLCounterStore() {
	db := sql.OpenDB(&exampleCounterDB{rows: map[string]exampleCounter{}})
	defer db.Close()
	store, err := resil.NewSQLCounterStore(db, "")
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	if err := store.CreateTable(ctx); err != nil {
		panic(err)
	}

	// Allow three logins a minute from one address. Each attempt adds one to
	// the counter, which starts over once the minute has passed.
	for i := 1; i <= 4; i++ {
		total, err := store.Add(ctx, "login:203.0.113.7", 1, time.Minute)
		if err != nil {
			panic(err)
		}
		fmt.Printf("attempt %d: total=%d limited=%v\n", i, total, total > 3)
	}

	// A one-time code expires after a millisecond. The sweep removes it and
	// keeps the login counter, which lives for a minute.
	if _, err := store.Add(ctx, "otp:alice", 1, time.Millisecond); err != nil {
		panic(err)
	}
	time.Sleep(10 * time.Millisecond)
	swept, err := store.DeleteExpired(ctx)
	if err != nil {
		panic(err)
	}
	logins, err := store.Load(ctx, "login:203.0.113.7")
	if err != nil {
		panic(err)
	}
	fmt.Printf("swept %d expired counter, login total=%d\n", swept, logins)

	// Output:
	// attempt 1: total=1 limited=false
	// attempt 2: total=2 limited=false
	// attempt 3: total=3 limited=false
	// attempt 4: total=4 limited=true
	// swept 1 expired counter, login total=4
}

// A hook sees each statement of the store, for tracing or metrics. With cask
// and obs/otelcask, convert the statement to a cask.Statement and pass it to
// the hook that traces the rest of your queries.
func ExampleSQLCounterStore_WithHook() {
	db := sql.OpenDB(&exampleCounterDB{rows: map[string]exampleCounter{}})
	defer db.Close()
	store, err := resil.NewSQLCounterStore(db, "")
	if err != nil {
		panic(err)
	}
	store = store.WithHook(func(ctx context.Context, s resil.SQLStatement) (context.Context, func(error)) {
		verb, _, _ := strings.Cut(s.SQL, " ")
		return ctx, func(err error) { fmt.Println(s.Op, verb, s.Table, err) }
	})
	ctx := context.Background()
	if err := store.CreateTable(ctx); err != nil {
		panic(err)
	}
	if _, err := store.Add(ctx, "login:203.0.113.7", 1, time.Minute); err != nil {
		panic(err)
	}

	// Output:
	// exec CREATE resil_counters <nil>
	// query INSERT resil_counters <nil>
}
