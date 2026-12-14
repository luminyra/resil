package resil

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// DefaultCounterTable is the table of a [SQLCounterStore] created with an
// empty name.
const DefaultCounterTable = "resil_counters"

var sqlTableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$`)

// SQLCounterStore is a [CounterStore] in a database/sql table, for services
// that already share a database and need no Redis or NATS for their limits.
// It keeps one row per counter:
//
//	CREATE TABLE IF NOT EXISTS resil_counters (
//		counter_key TEXT PRIMARY KEY,
//		total BIGINT NOT NULL,
//		expires_ms BIGINT NOT NULL
//	)
//
// expires_ms is when the counter may be forgotten, in Unix milliseconds. Add
// is a single upsert that starts the counter over once it has expired, so it
// needs no transaction:
//
//	INSERT INTO resil_counters AS cur (counter_key, total, expires_ms) VALUES ($1, $2, $3)
//	ON CONFLICT (counter_key) DO UPDATE SET
//		total = CASE WHEN cur.expires_ms <= $4 THEN EXCLUDED.total ELSE cur.total + EXCLUDED.total END,
//		expires_ms = CASE WHEN cur.expires_ms <= $4 THEN EXCLUDED.expires_ms ELSE cur.expires_ms END
//	RETURNING total
//
// and Load a primary-key read that ignores expired rows. The statements run
// on PostgreSQL and on SQLite 3.35 or later. Concurrent adds to one counter
// serialize on its row lock. Expiry is computed from the process's clock,
// like the windows of a [SharedLimiter], so keep clocks in sync.
//
// Rows are not removed when they expire: call [SQLCounterStore.DeleteExpired]
// from a periodic job. Run Add outside a transaction, since one that rolls
// back gives the calls back.
//
// Its statements go straight to database/sql, so a hook that a database
// library such as cask runs around its own statements does not see them; use
// [SQLCounterStore.WithHook] to trace or measure them.
//
// It is safe for concurrent use.
type SQLCounterStore struct {
	db     *sql.DB
	hook   SQLHook
	table  string
	schema string
	add    string
	load   string
	sweep  string
	now    func() time.Time
}

// NewSQLCounterStore returns a SQLCounterStore using table, or
// DefaultCounterTable if table is empty. The name may be qualified by a
// schema, as in "auth.rate_limits", and must consist of ASCII letters, digits
// and underscores; it is not quoted. Create the table with
// [SQLCounterStore.CreateTable] or add [SQLCounterStore.Schema] to your
// migrations.
func NewSQLCounterStore(db *sql.DB, table string) (*SQLCounterStore, error) {
	if db == nil {
		return nil, errors.New("resil: nil database")
	}
	if table == "" {
		table = DefaultCounterTable
	}
	if !sqlTableName.MatchString(table) {
		return nil, fmt.Errorf("resil: invalid table name %q", table)
	}
	return &SQLCounterStore{
		db:    db,
		table: table,
		schema: "CREATE TABLE IF NOT EXISTS " + table + " (\n" +
			"\tcounter_key TEXT PRIMARY KEY,\n" +
			"\ttotal BIGINT NOT NULL,\n" +
			"\texpires_ms BIGINT NOT NULL\n)",
		add: strings.Join([]string{
			"INSERT INTO " + table + " AS cur (counter_key, total, expires_ms) VALUES ($1, $2, $3)",
			"ON CONFLICT (counter_key) DO UPDATE SET",
			"total = CASE WHEN cur.expires_ms <= $4 THEN EXCLUDED.total ELSE cur.total + EXCLUDED.total END,",
			"expires_ms = CASE WHEN cur.expires_ms <= $4 THEN EXCLUDED.expires_ms ELSE cur.expires_ms END",
			"RETURNING total",
		}, " "),
		load:  "SELECT total FROM " + table + " WHERE counter_key = $1 AND expires_ms > $2",
		sweep: "DELETE FROM " + table + " WHERE expires_ms <= $1",
		now:   time.Now,
	}, nil
}

// SQLStatement describes one statement that a [SQLCounterStore] runs. Its
// fields match those of cask's Statement, so a cask hook, such as the
// OpenTelemetry one in obs/otelcask, can observe it.
type SQLStatement struct {
	Op    string // "query" or "exec"
	Table string // the store's table
	SQL   string // the statement, without its arguments
}

// SQLHook observes a statement. It returns the context to run the statement
// with and a function called with the statement's error when it finishes.
// A read that finds no row reports no error.
type SQLHook func(ctx context.Context, s SQLStatement) (context.Context, func(error))

// WithHook returns a copy of the store that reports each statement to hook,
// for tracing or metrics. The copy shares the table and the database. A nil
// hook removes the hook.
func (s *SQLCounterStore) WithHook(hook SQLHook) *SQLCounterStore {
	c := *s
	c.hook = hook
	return &c
}

// observe starts reporting a statement to the hook. Call the returned
// function with the statement's error.
func (s *SQLCounterStore) observe(ctx context.Context, op, query string) (context.Context, func(error)) {
	if s.hook != nil {
		if ctx, done := s.hook(ctx, SQLStatement{Op: op, Table: s.table, SQL: query}); done != nil {
			return ctx, done
		}
	}
	return ctx, func(error) {}
}

// Schema returns the CREATE TABLE IF NOT EXISTS statement for the table.
func (s *SQLCounterStore) Schema() string { return s.schema }

// CreateTable creates the table if it does not exist.
func (s *SQLCounterStore) CreateTable(ctx context.Context) error {
	ctx, done := s.observe(ctx, "exec", s.schema)
	_, err := s.db.ExecContext(ctx, s.schema)
	done(err)
	if err != nil {
		return fmt.Errorf("resil: create table %s: %w", s.table, err)
	}
	return nil
}

// Add adds n to key's counter in one upsert and returns the new total. A
// counter that does not exist or has expired starts at zero and expires ttl
// from now, rounded up to a millisecond.
func (s *SQLCounterStore) Add(ctx context.Context, key string, n int64, ttl time.Duration) (int64, error) {
	now := s.now()
	nowMS := now.UnixMilli()
	expires := now.Add(max(ttl, time.Millisecond) + time.Millisecond - 1).UnixMilli()
	var total int64
	ctx, done := s.observe(ctx, "query", s.add)
	err := s.db.QueryRowContext(ctx, s.add, key, n, expires, nowMS).Scan(&total)
	done(err)
	if err != nil {
		return 0, fmt.Errorf("resil: add to counter %q: %w", key, err)
	}
	return total, nil
}

// Load returns key's counter, or zero if it does not exist or has expired.
func (s *SQLCounterStore) Load(ctx context.Context, key string) (int64, error) {
	var total int64
	ctx, done := s.observe(ctx, "query", s.load)
	err := s.db.QueryRowContext(ctx, s.load, key, s.now().UnixMilli()).Scan(&total)
	if errors.Is(err, sql.ErrNoRows) {
		done(nil)
	} else {
		done(err)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("resil: load counter %q: %w", key, err)
	}
	return total, nil
}

// DeleteExpired removes the counters that have expired and returns how many
// there were. Call it from a periodic job, such as every few minutes; until
// then expired rows only take space, since Add and Load ignore them.
func (s *SQLCounterStore) DeleteExpired(ctx context.Context) (int64, error) {
	ctx, done := s.observe(ctx, "exec", s.sweep)
	result, err := s.db.ExecContext(ctx, s.sweep, s.now().UnixMilli())
	done(err)
	if err != nil {
		return 0, fmt.Errorf("resil: delete expired counters: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("resil: delete expired counters: %w", err)
	}
	return n, nil
}
