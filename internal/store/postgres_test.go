package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestOpenPostgresRequiresDSN(t *testing.T) {
	if _, err := OpenPostgres("   "); err == nil {
		t.Fatalf("expected error for empty DSN")
	}
}

func TestIsUniqueViolation(t *testing.T) {
	if !isUniqueViolation(&pgconn.PgError{Code: "23505"}) {
		t.Fatalf("expected 23505 to be recognized as unique violation")
	}
	if isUniqueViolation(&pgconn.PgError{Code: "42P01"}) {
		t.Fatalf("did not expect 42P01 to be unique violation")
	}
	if !isUniqueViolation(errors.New("duplicate key value violates unique constraint")) {
		t.Fatalf("expected duplicate key error string match")
	}
}

// fakePGDriver is a minimal database/sql driver that translates $N placeholders and strips
// PostgreSQL-only FOR UPDATE SKIP LOCKED clauses, delegating to an in-memory SQLite DB so
// PostgresStore SQL statements and Store semantics are exercised end-to-end without a daemon.
type fakePGDriver struct {
	mu      sync.Mutex
	queries []string
	backing *sql.DB
}

func (d *fakePGDriver) Open(string) (driver.Conn, error) {
	return &fakePGConn{drv: d}, nil
}

type fakePGConn struct {
	drv *fakePGDriver
	tx  *sql.Tx
}

func (c *fakePGConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (c *fakePGConn) Close() error                        { return nil }
func (c *fakePGConn) Begin() (driver.Tx, error)           { return c.BeginTx(context.Background(), driver.TxOptions{}) }

func (c *fakePGConn) BeginTx(ctx context.Context, _ driver.TxOptions) (driver.Tx, error) {
	tx, err := c.drv.backing.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return &fakePGTx{conn: c, tx: tx}, nil
}

type fakePGTx struct {
	conn *fakePGConn
	tx   *sql.Tx
}

func (t *fakePGTx) Commit() error {
	t.conn.tx = nil
	return t.tx.Commit()
}

func (t *fakePGTx) Rollback() error {
	t.conn.tx = nil
	return t.tx.Rollback()
}

func rewritePGToSQLite(q string) string {
	out := strings.ReplaceAll(q, "FOR UPDATE SKIP LOCKED", "")
	// Replace $12..$1 with ? in descending order so $10 doesn't get partially replaced.
	for i := 15; i >= 1; i-- {
		out = strings.ReplaceAll(out, "$"+itoa(i), "?")
	}
	return out
}

func itoa(n int) string {
	if n < 10 {
		return string(rune('0' + n))
	}
	return string(rune('0'+n/10)) + string(rune('0'+n%10))
}

func namedToAny(args []driver.NamedValue) []any {
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

func (c *fakePGConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.drv.mu.Lock()
	c.drv.queries = append(c.drv.queries, query)
	c.drv.mu.Unlock()
	if c.tx != nil {
		return c.tx.ExecContext(ctx, rewritePGToSQLite(query), namedToAny(args)...)
	}
	return c.drv.backing.ExecContext(ctx, rewritePGToSQLite(query), namedToAny(args)...)
}

func (c *fakePGConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.drv.mu.Lock()
	c.drv.queries = append(c.drv.queries, query)
	c.drv.mu.Unlock()
	var (
		rows *sql.Rows
		err  error
	)
	if c.tx != nil {
		rows, err = c.tx.QueryContext(ctx, rewritePGToSQLite(query), namedToAny(args)...)
	} else {
		rows, err = c.drv.backing.QueryContext(ctx, rewritePGToSQLite(query), namedToAny(args)...)
	}
	if err != nil {
		return nil, err
	}
	cols, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		return nil, err
	}
	return &fakePGRows{rows: rows, cols: cols}, nil
}

type fakePGRows struct {
	rows *sql.Rows
	cols []string
}

func (r *fakePGRows) Columns() []string { return r.cols }
func (r *fakePGRows) Close() error      { return r.rows.Close() }
func (r *fakePGRows) Next(dest []driver.Value) error {
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	ptrs := make([]any, len(dest))
	vals := make([]any, len(dest))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := r.rows.Scan(ptrs...); err != nil {
		return err
	}
	for i, v := range vals {
		dest[i] = v
	}
	return nil
}

func TestPostgresStoreContractWithMockDriver(t *testing.T) {
	backing, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open sqlite backing: %v", err)
	}
	backing.SetMaxOpenConns(1)
	defer func() { _ = backing.Close() }()

	drv := &fakePGDriver{backing: backing}
	db := sql.OpenDB(&fakePGConnector{drv: drv})
	st, err := NewPostgresFromDB(db, true)
	if err != nil {
		t.Fatalf("NewPostgresFromDB: %v", err)
	}
	defer func() { _ = st.Close() }()

	ctx := context.Background()
	if err := st.UpsertWorker(ctx, Worker{NodeID: "pg-w1", Transport: "http", Encoder: "svt-av1", MaxConcurrent: 2}); err != nil {
		t.Fatalf("UpsertWorker: %v", err)
	}
	job, err := st.Enqueue(ctx, "/media/pg.mkv", "/media/pg.AV1.mkv", 5000)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := st.Enqueue(ctx, "/media/pg.mkv", "", 5000); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}

	lease, err := st.Lease(ctx, "pg-w1", time.Minute)
	if err != nil || lease == nil || lease.JobID != job.ID {
		t.Fatalf("Lease: lease=%+v err=%v", lease, err)
	}

	// Verify FOR UPDATE SKIP LOCKED was issued.
	foundSkipLocked := false
	drv.mu.Lock()
	for _, q := range drv.queries {
		if strings.Contains(q, "FOR UPDATE SKIP LOCKED") {
			foundSkipLocked = true
			break
		}
	}
	drv.mu.Unlock()
	if !foundSkipLocked {
		t.Fatalf("expected FOR UPDATE SKIP LOCKED in Postgres Lease query")
	}

	if err := st.Heartbeat(ctx, job.ID, "bad-token", time.Minute, 1, 5); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease, got %v", err)
	}
	if err := st.Heartbeat(ctx, job.ID, lease.LeaseToken, time.Minute, 3, 5); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if err := st.TransitionFenced(ctx, job.ID, lease.LeaseToken, StateVerifying); err != nil {
		t.Fatalf("TransitionFenced: %v", err)
	}
	if err := st.Commit(ctx, job.ID, lease.LeaseToken, "/media/pg.AV1.mkv", 5000, 2000); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := st.UpdateHookStatus(ctx, job.ID, HookSent, ""); err != nil {
		t.Fatalf("UpdateHookStatus: %v", err)
	}

	stats, err := st.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.ByState[StateDone] != 1 || stats.TotalSaved != 3000 || stats.ActiveWorkers != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

type fakePGConnector struct{ drv *fakePGDriver }

func (c *fakePGConnector) Connect(context.Context) (driver.Conn, error) { return c.drv.Open("") }
func (c *fakePGConnector) Driver() driver.Driver                        { return c.drv }

func TestPostgresIntegration(t *testing.T) {
	dsn := os.Getenv("AV1AN_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("AV1AN_TEST_POSTGRES_DSN not set")
	}
	st, err := OpenPostgres(dsn)
	if err != nil {
		t.Fatalf("OpenPostgres: %v", err)
	}
	defer func() { _ = st.Close() }()
	if _, err := st.Stats(context.Background()); err != nil {
		t.Fatalf("Stats: %v", err)
	}
}
