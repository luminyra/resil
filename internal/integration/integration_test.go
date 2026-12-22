// Package integration runs resil.SQLCounterStore against real databases. It
// is a separate module so that the drivers stay out of resil's
// dependencies; run it with make integration.
package integration

import (
	"database/sql"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/resil"
	_ "modernc.org/sqlite"
)

func TestIntegrationSQLite(t *testing.T) {
	dsn := "file:" + filepath.Join(t.TempDir(), "resil.sqlite") + "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)"
	db := open(t, "sqlite", dsn)
	run(t, db, "resil_counters")
	run(t, db, "main.rate_limits")
}

func TestIntegrationPostgres(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN is not set")
	}
	db := open(t, "pgx", dsn)
	if _, err := db.Exec("CREATE SCHEMA IF NOT EXISTS auth"); err != nil {
		t.Fatal(err)
	}
	run(t, db, "resil_counters")
	run(t, db, "auth.rate_limits")
}

func open(t *testing.T, driver, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func run(t *testing.T, db *sql.DB, table string) {
	t.Run(table, func(t *testing.T) {
		ctx := t.Context()
		store, err := resil.NewSQLCounterStore(db, table)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // idempotent
			if err := store.CreateTable(ctx); err != nil {
				t.Fatal(err)
			}
		}
		keysThatAreNotText(t, store)
		if _, err := db.ExecContext(ctx, "DELETE FROM "+table); err != nil {
			t.Fatal(err)
		}

		t.Run("add and load", func(t *testing.T) {
			for _, step := range []struct{ n, want int64 }{{3, 3}, {2, 5}} {
				got, err := store.Add(ctx, "add", step.n, time.Minute)
				if err != nil || got != step.want {
					t.Fatalf("Add(%d) = %d, %v, want %d", step.n, got, err, step.want)
				}
			}
			if got, err := store.Load(ctx, "add"); got != 5 || err != nil {
				t.Fatalf("Load = %d, %v, want 5", got, err)
			}
			if got, err := store.Load(ctx, "missing"); got != 0 || err != nil {
				t.Fatalf("Load of a missing key = %d, %v, want 0", got, err)
			}
		})

		t.Run("expiry", func(t *testing.T) {
			if _, err := store.Add(ctx, "expiry", 4, 50*time.Millisecond); err != nil {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
			if got, err := store.Load(ctx, "expiry"); got != 0 || err != nil {
				t.Fatalf("Load after expiry = %d, %v, want 0", got, err)
			}
			if got, err := store.Add(ctx, "expiry", 1, time.Minute); got != 1 || err != nil {
				t.Fatalf("Add after expiry = %d, %v, want 1", got, err)
			}
			if _, err := store.Add(ctx, "gone", 1, time.Millisecond); err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
			n, err := store.DeleteExpired(ctx)
			if err != nil || n != 1 {
				t.Fatalf("DeleteExpired = %d, %v, want 1", n, err)
			}
			if got, err := store.Load(ctx, "expiry"); got != 1 || err != nil {
				t.Fatalf("Load of a live counter after DeleteExpired = %d, %v, want 1", got, err)
			}
		})

		t.Run("concurrent adds", func(t *testing.T) {
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 25 {
						if _, err := store.Add(ctx, "concurrent", 1, time.Minute); err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			wg.Wait()
			if got, err := store.Load(ctx, "concurrent"); got != 200 || err != nil {
				t.Fatalf("Load = %d, %v, want 200", got, err)
			}
		})

		t.Run("shared limiter", func(t *testing.T) {
			cfg := resil.SharedLimiterConfig{Limit: 5, Window: time.Hour, Failure: resil.FailClosed}
			a, err := resil.NewSharedLimiter(store, "login", cfg)
			if err != nil {
				t.Fatal(err)
			}
			b, err := resil.NewSharedLimiter(store, "login", cfg)
			if err != nil {
				t.Fatal(err)
			}
			admitted := 0
			for i := range 10 {
				l := a
				if i%2 == 1 {
					l = b
				}
				if l.Allow(ctx, "203.0.113.7") {
					admitted++
				}
			}
			if admitted != 5 {
				t.Fatalf("two limiters admitted %d calls, want 5", admitted)
			}
		})
	})
}

// PostgreSQL refuses NUL and invalid UTF-8 in text. Such keys, as a client
// may send, must be limited like any other rather than count as an outage.
func keysThatAreNotText(t *testing.T, store *resil.SQLCounterStore) {
	l, err := resil.NewSharedLimiter(store, "not-text", resil.SharedLimiterConfig{
		Limit: 1, Window: time.Hour, Failure: resil.FailOpen, StoreTimeout: 10 * time.Second,
		OnStoreError: func(err error) { t.Error(err) },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"x\x00", "x\xff", "\xc3\x28", "clean"} {
		if !l.Allow(t.Context(), key) || l.Allow(t.Context(), key) {
			t.Errorf("key %q was not limited on its own", key)
		}
	}
}
