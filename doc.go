// Package resil makes calls to databases, APIs and other services survive
// their failures, with retries, circuit breakers and timeouts for Go 1.27.
//
// # Retry, Breaker and Timeout
//
// A [Retry] runs an operation again after a failure, with exponential backoff
// and jitter. Its zero value is ready to use, and [Stop] marks an error as not
// worth retrying. A [Breaker] stops calling a dependency that keeps failing
// and fails fast with [ErrOpen] until a probe call succeeds. A [Timeout]
// limits how long a call may take, and reports [ErrTimeout] when its own
// deadline fires rather than the caller's.
//
// All three have the same two methods: Do for operations that return only an
// error, and Get, a generic method, for operations that also return a value:
//
//	user, err := resil.Retry{Attempts: 5}.Get(ctx, func(ctx context.Context) (User, error) {
//		return client.FetchUser(ctx, id)
//	})
//
// # Combining them
//
// The building blocks nest as closures, so the order is visible at the call
// site. The usual order is a Retry around a Breaker around a Timeout: each
// attempt goes through the breaker and gets its own deadline, an attempt
// that times out is retried and counted as a failure, and retrying stops at
// once when the breaker opens:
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
// Nothing starts a goroutine: operations run on the caller's goroutine and
// must return when their context ends. Time-dependent behavior uses the
// [time] package directly, so tests can control it with [testing/synctest].
package resil
