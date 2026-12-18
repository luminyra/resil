// Package resil makes calls to databases, APIs and other services survive
// their failures, with retries, circuit breakers, bulkheads, rate limiters,
// hedged calls and timeouts for Go 1.27.
//
// # Retry, Breaker, Bulkhead, Limiter, Hedge and Timeout
//
// A [Retry] runs an operation again after a failure, with exponential backoff
// and jitter. Its zero value is ready to use, and [Stop] marks an error as not
// worth retrying. A [Breaker] stops calling a dependency that keeps failing
// and fails fast with [ErrOpen] until a probe call succeeds. A [Bulkhead]
// caps how many calls run against a dependency at once and fails fast with
// [ErrFull] when no slot frees up in time. A [Limiter] keeps calls within a
// rate, such as an API's quota, and fails fast with [ErrLimited] when no
// token would be available in time. All three errors match [ErrRejected],
// which Retry does not retry and Breaker does not count. A [Hedge] starts a
// backup call when the first one is slow and uses whichever succeeds first. A
// [Timeout] limits how long a call may take, and reports [ErrTimeout] when its
// own deadline fires rather than the caller's.
//
// Loops that retry by themselves wait out a Retry's backoff with
// [Retry.Wait], or any wait with [Sleep], and [ParseRetryAfter] reads a
// server's Retry-After header.
//
// All six have the same two methods: Do for operations that return only an
// error, and Get, a generic method, for operations that also return a value:
//
//	user, err := resil.Retry{Attempts: 5}.Get(ctx, func(ctx context.Context) (User, error) {
//		return client.FetchUser(ctx, id)
//	})
//
// # Overload protection and load balancing
//
// For gateways, proxies and busy servers, a [RetryBudget] caps retries to a
// share of recent requests, alone or as [Retry.Budget]. An [AdaptiveLimiter]
// caps calls in flight at a limit it finds from observed latency (Netflix's
// Gradient2), and a [Shedder] rejects work while the process's CPU usage is
// above a threshold; both fail fast with [ErrOverloaded], which matches
// ErrRejected. For load balancers, a [PeakEWMA] tracks an endpoint's latency
// as Finagle and Linkerd do, and an [OutlierDetector] ejects endpoints that
// keep failing, with Envoy's semantics: exponential backoff and a cap on the
// share of endpoints ejected at once.
//
// # Limits and bans shared by every process
//
// A [Limiter] and a [KeyedLimiter] count in the process. For anti-abuse
// limits that must hold however requests are spread over nodes, a
// [SharedLimiter] keeps per-key counters in a [CounterStore] that every
// process shares, and a [Bans] bans keys that keep misbehaving for
// escalating durations, with records in a [BanStore]. Both keep what they
// can in the process, so that most calls do not wait on the store, and
// follow an explicit [StoreFailure] policy when it cannot be reached.
// [MemoryCounterStore] and [MemoryBanStore] serve tests and single
// processes; github.com/luminyra/resil/nats implements both stores on NATS
// JetStream.
//
// # Combining them
//
// The building blocks nest as closures, so the order is visible at the call
// site. The usual order is a Retry around a Breaker around a Timeout: each
// attempt goes through the breaker and gets its own deadline, an attempt
// that times out is retried and counted as a failure, and retrying stops at
// once when the breaker opens. A Bulkhead goes between the Retry and the
// Breaker, so that each attempt holds a slot only while it runs. A Limiter
// goes right outside the Bulkhead, so that every attempt takes a token and a
// call waiting for a token holds no slot. A Hedge goes right inside the
// Retry, so that every backup call goes through the limiter, the bulkhead
// and the breaker; a backup call cancelled because another call won is not
// counted:
//
//	user, err := retry.Get(ctx, func(ctx context.Context) (User, error) {
//		return breaker.Get(ctx, func(ctx context.Context) (User, error) {
//			return resil.Timeout(2*time.Second).Get(ctx, func(ctx context.Context) (User, error) {
//				return client.FetchUser(ctx, id)
//			})
//		})
//	})
//
// # Behavior
//
// Errors are returned unchanged, so [errors.Is] and [errors.As] keep working.
// A call the caller cancelled is neither retried nor counted by a breaker.
// Only Hedge starts goroutines, one per call, and waits for all of them
// before it returns; the other building blocks run operations on the caller's
// goroutine. A Shedder samples CPU usage on one goroutine of its own until
// it is closed. Operations must return when their context ends. Time-dependent behavior uses the
// [time] package directly, so tests can control it with [testing/synctest].
package resil
