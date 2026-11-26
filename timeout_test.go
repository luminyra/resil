package resil

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestTimeoutFires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := Timeout(time.Second).Do(t.Context(), func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if !errors.Is(err, ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v", err)
		}
		if want := "resil: timed out after 1s: context deadline exceeded"; err.Error() != want {
			t.Fatalf("err = %q, want %q", err, want)
		}
		if d := time.Since(start); d != time.Second {
			t.Fatalf("returned after %s", d)
		}
	})
}

func TestTimeoutPassesThroughResult(t *testing.T) {
	v, err := Timeout(time.Second).Get(t.Context(), func(context.Context) (int, error) { return 3, nil })
	if v != 3 || err != nil {
		t.Fatalf("got %d, %v", v, err)
	}
	err = Timeout(time.Second).Do(t.Context(), func(context.Context) error { return errBoom })
	if err != errBoom {
		t.Fatalf("err = %v", err)
	}
}

func TestTimeoutSuccessAfterDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		err := Timeout(time.Second).Do(t.Context(), func(context.Context) error {
			time.Sleep(2 * time.Second) // ignores ctx but succeeds
			return nil
		})
		if err != nil {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestTimeoutKeepsCallerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := Timeout(time.Minute).Do(ctx, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if errors.Is(err, ErrTimeout) || err != context.DeadlineExceeded {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestTimeoutValidation(t *testing.T) {
	for _, d := range []Timeout{0, -1} {
		called := false
		err := d.Do(t.Context(), func(context.Context) error { called = true; return nil })
		if err == nil || called {
			t.Errorf("Timeout(%d): err = %v, called = %v", d, err, called)
		}
	}
}
