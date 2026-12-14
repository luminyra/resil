package resil

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// counterDB is a database/sql driver that emulates the SQLCounterStore
// statements on a map, so the store runs through database/sql without a
// server. The integration module runs the same statements on PostgreSQL and
// SQLite.
type counterDB struct {
	mu       sync.Mutex
	rows     map[string]counterRow
	execs    []string
	err      error // returned by every statement when set
	rowsErr  error // returned by RowsAffected when set
	lastArgs []driver.NamedValue
}

type counterRow struct{ total, expires int64 }

func (d *counterDB) open(t *testing.T) *sql.DB {
	db := sql.OpenDB(d)
	t.Cleanup(func() { db.Close() })
	return db
}

func (d *counterDB) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *counterDB) Driver() driver.Driver                        { return nil }
func (d *counterDB) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not supported")
}
func (d *counterDB) Close() error              { return nil }
func (d *counterDB) Begin() (driver.Tx, error) { return nil, errors.New("transactions not supported") }

type deleted struct {
	n   int64
	err error
}

func (r deleted) LastInsertId() (int64, error) { return 0, errors.New("not supported") }
func (r deleted) RowsAffected() (int64, error) { return r.n, r.err }

func (d *counterDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return nil, d.err
	}
	d.execs = append(d.execs, query)
	if strings.HasPrefix(query, "DELETE FROM ") {
		now := args[0].Value.(int64)
		var n int64
		for k, r := range d.rows {
			if r.expires <= now {
				delete(d.rows, k)
				n++
			}
		}
		return deleted{n, d.rowsErr}, nil
	}
	return driver.RowsAffected(0), nil
}

func (d *counterDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.err != nil {
		return nil, d.err
	}
	d.lastArgs = args
	if d.rows == nil {
		d.rows = map[string]counterRow{}
	}
	switch {
	case strings.HasPrefix(query, "INSERT INTO ") && strings.HasSuffix(query, " RETURNING total") && len(args) == 4:
		key, n := args[0].Value.(string), args[1].Value.(int64)
		expires, now := args[2].Value.(int64), args[3].Value.(int64)
		r, ok := d.rows[key]
		if !ok || r.expires <= now {
			r = counterRow{expires: expires}
		}
		r.total += n
		d.rows[key] = r
		return &totalRows{totals: []int64{r.total}}, nil
	case strings.HasPrefix(query, "SELECT total FROM ") && len(args) == 2:
		key, now := args[0].Value.(string), args[1].Value.(int64)
		if r, ok := d.rows[key]; ok && r.expires > now {
			return &totalRows{totals: []int64{r.total}}, nil
		}
		return &totalRows{}, nil
	}
	return nil, errors.New("unexpected query: " + query)
}

type totalRows struct{ totals []int64 }

func (r *totalRows) Columns() []string { return []string{"total"} }
func (r *totalRows) Close() error      { return nil }
func (r *totalRows) Next(dest []driver.Value) error {
	if len(r.totals) == 0 {
		return io.EOF
	}
	dest[0], r.totals = r.totals[0], r.totals[1:]
	return nil
}

func TestSQLCounterStore(t *testing.T) {
	fake := &counterDB{}
	store, err := NewSQLCounterStore(fake.open(t), "")
	if err != nil {
		t.Fatal(err)
	}
	now := time.UnixMilli(1_000_000)
	store.now = func() time.Time { return now }
	ctx := t.Context()

	if err := store.CreateTable(ctx); err != nil {
		t.Fatal(err)
	}
	if len(fake.execs) != 1 || fake.execs[0] != store.Schema() || !strings.Contains(store.Schema(), "CREATE TABLE IF NOT EXISTS resil_counters (") {
		t.Errorf("CreateTable ran %q", fake.execs)
	}

	for _, step := range []struct{ n, want int64 }{{3, 3}, {2, 5}} {
		got, err := store.Add(ctx, "k", step.n, 2*time.Second)
		if err != nil || got != step.want {
			t.Fatalf("Add(%d) = %d, %v, want %d", step.n, got, err, step.want)
		}
	}
	if expires := fake.lastArgs[2].Value.(int64); expires != now.UnixMilli()+2000 {
		t.Errorf("expires_ms = %d, want %d", expires, now.UnixMilli()+2000)
	}
	if got, err := store.Load(ctx, "k"); got != 5 || err != nil {
		t.Errorf("Load = %d, %v, want 5", got, err)
	}
	if got, err := store.Load(ctx, "missing"); got != 0 || err != nil {
		t.Errorf("Load of a missing key = %d, %v, want 0", got, err)
	}

	// A sub-millisecond TTL is rounded up, and a non-positive one lasts a
	// millisecond.
	store.Add(ctx, "short", 1, 1500*time.Microsecond)
	if expires := fake.lastArgs[2].Value.(int64); expires != now.UnixMilli()+2 {
		t.Errorf("expires_ms for 1.5ms = %d, want %d", expires, now.UnixMilli()+2)
	}
	store.Add(ctx, "zero", 1, 0)
	if expires := fake.lastArgs[2].Value.(int64); expires != now.UnixMilli()+1 {
		t.Errorf("expires_ms for 0 = %d, want %d", expires, now.UnixMilli()+1)
	}

	// Once expired, a counter reads as zero and starts over.
	now = now.Add(2 * time.Second)
	if got, err := store.Load(ctx, "k"); got != 0 || err != nil {
		t.Errorf("Load after expiry = %d, %v, want 0", got, err)
	}
	if got, err := store.Add(ctx, "k", 1, time.Second); got != 1 || err != nil {
		t.Errorf("Add after expiry = %d, %v, want 1", got, err)
	}
	if n, err := store.DeleteExpired(ctx); n != 2 || err != nil { // short and zero
		t.Errorf("DeleteExpired = %d, %v, want 2", n, err)
	}
	if _, ok := fake.rows["k"]; !ok || len(fake.rows) != 1 {
		t.Errorf("rows after DeleteExpired: %v", fake.rows)
	}

	fake.rowsErr = errors.New("no row count")
	if _, err := store.DeleteExpired(ctx); !errors.Is(err, fake.rowsErr) {
		t.Errorf("DeleteExpired error = %v", err)
	}
	fake.rowsErr = nil

	fake.err = errors.New("connection refused")
	if _, err := store.Add(ctx, "k", 1, time.Second); !errors.Is(err, fake.err) || !strings.Contains(err.Error(), "resil: add to counter") {
		t.Errorf("Add error = %v", err)
	}
	if _, err := store.Load(ctx, "k"); !errors.Is(err, fake.err) || !strings.Contains(err.Error(), "resil: load counter") {
		t.Errorf("Load error = %v", err)
	}
	if _, err := store.DeleteExpired(ctx); !errors.Is(err, fake.err) {
		t.Errorf("DeleteExpired error = %v", err)
	}
	if err := store.CreateTable(ctx); !errors.Is(err, fake.err) {
		t.Errorf("CreateTable error = %v", err)
	}
}

func TestSQLCounterStoreSharedLimiter(t *testing.T) {
	fake := &counterDB{}
	store, err := NewSQLCounterStore(fake.open(t), "auth.rate_limits")
	if err != nil {
		t.Fatal(err)
	}
	l := mustShared(t, store, SharedLimiterConfig{Limit: 5, Window: time.Hour, Failure: FailClosed})
	if got := allowN(l, "1.2.3.4", 10); got != 5 {
		t.Errorf("admitted %d of 10, want 5", got)
	}
	// A second process sharing the table sees the same counter.
	other := mustShared(t, store, SharedLimiterConfig{Limit: 5, Window: time.Hour, Failure: FailClosed})
	if other.Allow(t.Context(), "1.2.3.4") {
		t.Error("another limiter on the same table admitted a call over the limit")
	}
}

func TestNewSQLCounterStore(t *testing.T) {
	db := (&counterDB{}).open(t)
	if _, err := NewSQLCounterStore(nil, ""); err == nil {
		t.Error("nil database accepted")
	}
	for _, name := range []string{"rate_limits", "auth.rate_limits", "_c2"} {
		store, err := NewSQLCounterStore(db, name)
		if err != nil || !strings.Contains(store.add, "INSERT INTO "+name+" AS cur") {
			t.Errorf("NewSQLCounterStore(%q) = %v", name, err)
		}
	}
	for _, name := range []string{"c; DROP TABLE users", "a.b.c", "1c", `"c"`, "a-b"} {
		if _, err := NewSQLCounterStore(db, name); err == nil {
			t.Errorf("NewSQLCounterStore(%q) accepted", name)
		}
	}
}

func TestSQLCounterStoreHook(t *testing.T) {
	fake := &counterDB{}
	plain, err := NewSQLCounterStore(fake.open(t), "auth.rate_limits")
	if err != nil {
		t.Fatal(err)
	}
	type ctxKey struct{}
	type seen struct {
		stmt   SQLStatement
		err    error
		marked bool
	}
	var got []seen
	store := plain.WithHook(func(ctx context.Context, s SQLStatement) (context.Context, func(error)) {
		i := len(got)
		got = append(got, seen{stmt: s})
		return context.WithValue(ctx, ctxKey{}, true), func(err error) { got[i].err = err; got[i].marked = true }
	})
	if plain.hook != nil {
		t.Fatal("WithHook changed the original store")
	}
	ctx := t.Context()
	store.CreateTable(ctx)
	store.Add(ctx, "k", 1, time.Second)
	store.Load(ctx, "missing")
	store.DeleteExpired(ctx)
	fake.err = errors.New("connection refused")
	store.Load(ctx, "k")

	want := []struct{ op, sql string }{
		{"exec", store.schema}, {"query", store.add}, {"query", store.load}, {"exec", store.sweep}, {"query", store.load},
	}
	if len(got) != len(want) {
		t.Fatalf("hook saw %d statements, want %d", len(got), len(want))
	}
	for i, w := range want {
		g := got[i]
		if g.stmt != (SQLStatement{Op: w.op, Table: "auth.rate_limits", SQL: w.sql}) || !g.marked {
			t.Errorf("statement %d = %+v, finished %v", i, g.stmt, g.marked)
		}
		if wantErr := i == len(want)-1; (g.err != nil) != wantErr {
			t.Errorf("statement %d reported error %v", i, g.err) // a missing row is no error
		}
	}

	// A hook that returns no finish function, and a nil hook, are fine.
	fake.err = nil
	quiet := plain.WithHook(func(ctx context.Context, _ SQLStatement) (context.Context, func(error)) { return ctx, nil })
	if _, err := quiet.Add(ctx, "k", 1, time.Second); err != nil {
		t.Error(err)
	}
	if _, err := store.WithHook(nil).Add(ctx, "k", 1, time.Second); err != nil || len(got) != len(want) {
		t.Errorf("nil hook: %v, hook saw %d statements", err, len(got))
	}
}
