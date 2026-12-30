package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const postgresSchema = `
CREATE TABLE IF NOT EXISTS jobs (
	id TEXT PRIMARY KEY,
	src_path TEXT NOT NULL UNIQUE,
	dst_path TEXT NOT NULL,
	state TEXT NOT NULL,
	lease_token TEXT NOT NULL DEFAULT '',
	worker_id TEXT NOT NULL DEFAULT '',
	lease_expires_at BIGINT NOT NULL DEFAULT 0,
	scene_current INTEGER NOT NULL DEFAULT 0,
	scene_total INTEGER NOT NULL DEFAULT 0,
	orig_size_bytes BIGINT NOT NULL DEFAULT 0,
	new_size_bytes BIGINT NOT NULL DEFAULT 0,
	attempts INTEGER NOT NULL DEFAULT 0,
	error_log TEXT NOT NULL DEFAULT '',
	hook_status TEXT NOT NULL DEFAULT 'pending',
	hook_error TEXT NOT NULL DEFAULT '',
	created_at BIGINT NOT NULL,
	updated_at BIGINT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_state_expires ON jobs(state, lease_expires_at);

CREATE TABLE IF NOT EXISTS workers (
	node_id TEXT PRIMARY KEY,
	transport TEXT NOT NULL,
	encoder TEXT NOT NULL,
	max_concurrent INTEGER NOT NULL DEFAULT 1,
	active_job_id TEXT NOT NULL DEFAULT '',
	last_seen_at BIGINT NOT NULL
);
`

// PostgresStore implements Store on top of PostgreSQL with row-level FOR UPDATE SKIP LOCKED leasing.
type PostgresStore struct {
	db *sql.DB
}

var _ Store = (*PostgresStore)(nil)

func OpenPostgres(dsn string) (*PostgresStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres dsn is required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(30 * time.Minute)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return NewPostgresFromDB(db, true)
}

func NewPostgresFromDB(db *sql.DB, initSchema bool) (*PostgresStore, error) {
	if db == nil {
		return nil, errors.New("nil sql.DB")
	}
	if initSchema {
		if _, err := db.Exec(postgresSchema); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("init postgres schema: %w", err)
		}
	}
	return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate key") || strings.Contains(msg, "unique")
}

func (s *PostgresStore) Enqueue(ctx context.Context, srcPath, dstPath string, origSize int64) (*Job, error) {
	now := time.Now().UTC()
	id := uuid.NewString()
	if dstPath == "" {
		dstPath = srcPath
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO jobs (id, src_path, dst_path, state, orig_size_bytes, hook_status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`, id, srcPath, dstPath, string(StateQueued), origSize, string(HookPending), now.UnixNano(), now.UnixNano())
	if err != nil {
		if isUniqueViolation(err) {
			return nil, ErrDuplicate
		}
		return nil, err
	}
	return s.GetJob(ctx, id)
}

func (s *PostgresStore) GetJob(ctx context.Context, id string) (*Job, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, src_path, dst_path, state, lease_token, worker_id, lease_expires_at,
		       scene_current, scene_total, orig_size_bytes, new_size_bytes, attempts,
		       error_log, hook_status, hook_error, created_at, updated_at
		FROM jobs WHERE id = $1
	`, id)
	j, err := scanJob(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return j, err
}

func (s *PostgresStore) ListJobs(ctx context.Context, filter ListFilter) ([]Job, int, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 200 {
		limit = 25
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var where string
	var args []any
	nextParam := 1
	if filter.State != "" {
		where = fmt.Sprintf("WHERE state = $%d", nextParam)
		args = append(args, string(filter.State))
		nextParam++
	}

	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	query := fmt.Sprintf(`
		SELECT id, src_path, dst_path, state, lease_token, worker_id, lease_expires_at,
		       scene_current, scene_total, orig_size_bytes, new_size_bytes, attempts,
		       error_log, hook_status, hook_error, created_at, updated_at
		FROM jobs %s ORDER BY created_at DESC LIMIT $%d OFFSET $%d`, where, nextParam, nextParam+1)
	qArgs := append(append([]any{}, args...), limit, offset)
	rows, err := s.db.QueryContext(ctx, query, qArgs...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	jobs := make([]Job, 0)
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, 0, err
		}
		jobs = append(jobs, *j)
	}
	return jobs, total, rows.Err()
}

func (s *PostgresStore) Lease(ctx context.Context, workerID string, ttl time.Duration) (*Lease, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	now := time.Now().UTC()
	nowNano := now.UnixNano()
	var id, srcPath, dstPath string
	err = tx.QueryRowContext(ctx, `
		SELECT id, src_path, dst_path FROM jobs
		WHERE state = $1 OR (state = $2 AND lease_expires_at > 0 AND lease_expires_at < $3)
		ORDER BY created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`, string(StateQueued), string(StateEncoding), nowNano).Scan(&id, &srcPath, &dstPath)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	token := uuid.NewString()
	expires := now.Add(ttl)
	_, err = tx.ExecContext(ctx, `
		UPDATE jobs
		SET state = $1, lease_token = $2, worker_id = $3, lease_expires_at = $4,
		    attempts = attempts + 1, updated_at = $5
		WHERE id = $6
	`, string(StateEncoding), token, workerID, expires.UnixNano(), nowNano, id)
	if err != nil {
		return nil, err
	}
	_, _ = tx.ExecContext(ctx, `
		UPDATE workers SET active_job_id = $1, last_seen_at = $2 WHERE node_id = $3
	`, id, nowNano, workerID)

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Lease{
		JobID:      id,
		SrcPath:    srcPath,
		DstPath:    dstPath,
		LeaseToken: token,
		ExpiresAt:  expires,
	}, nil
}

func (s *PostgresStore) Heartbeat(ctx context.Context, jobID, leaseToken string, ttl time.Duration, sceneCurrent, sceneTotal int) error {
	now := time.Now().UTC()
	expires := now.Add(ttl)
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET lease_expires_at = $1, scene_current = $2, scene_total = $3, updated_at = $4
		WHERE id = $5 AND lease_token = $6 AND state IN ($7, $8, $9)
	`, expires.UnixNano(), sceneCurrent, sceneTotal, now.UnixNano(),
		jobID, leaseToken, string(StateEncoding), string(StateVerifying), string(StateSwapping))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	return nil
}

func (s *PostgresStore) TransitionFenced(ctx context.Context, jobID, leaseToken string, next JobState) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET state = $1, updated_at = $2
		WHERE id = $3 AND lease_token = $4
	`, string(next), now, jobID, leaseToken)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	return nil
}

func (s *PostgresStore) Commit(ctx context.Context, jobID, leaseToken, dstPath string, origSize, newSize int64) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = $1, dst_path = $2, orig_size_bytes = CASE WHEN $3 > 0 THEN $4 ELSE orig_size_bytes END,
		    new_size_bytes = $5, lease_token = '', lease_expires_at = 0, updated_at = $6
		WHERE id = $7 AND lease_token = $8 AND state IN ($9, $10, $11, $12)
	`, string(StateDone), dstPath, origSize, origSize, newSize, now,
		jobID, leaseToken, string(StateEncoding), string(StateVerifying), string(StateSwapping), string(StateNotifying))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = $1`, jobID)
	return nil
}

func (s *PostgresStore) Fail(ctx context.Context, jobID, leaseToken, errLog string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = $1, error_log = $2, lease_token = '', lease_expires_at = 0, updated_at = $3
		WHERE id = $4 AND lease_token = $5
	`, string(StateFailed), errLog, now, jobID, leaseToken)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = $1`, jobID)
	return nil
}

func (s *PostgresStore) Retry(ctx context.Context, jobID string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = $1, lease_token = '', worker_id = '', lease_expires_at = 0,
		    error_log = '', hook_status = $2, hook_error = '', updated_at = $3
		WHERE id = $4 AND state IN ($5, $6)
	`, string(StateQueued), string(HookPending), now, jobID, string(StateFailed), string(StateCancelled))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidMove
	}
	return nil
}

func (s *PostgresStore) Cancel(ctx context.Context, jobID string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = $1, lease_token = '', lease_expires_at = 0, updated_at = $2
		WHERE id = $3 AND state IN ($4, $5)
	`, string(StateCancelled), now, jobID, string(StateQueued), string(StateEncoding))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidMove
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = $1`, jobID)
	return nil
}

func (s *PostgresStore) UpdateHookStatus(ctx context.Context, jobID string, status HookStatus, hookErr string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET hook_status = $1, hook_error = $2, updated_at = $3 WHERE id = $4
	`, string(status), hookErr, now, jobID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *PostgresStore) UpsertWorker(ctx context.Context, w Worker) error {
	now := w.LastSeenAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workers (node_id, transport, encoder, max_concurrent, active_job_id, last_seen_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT(node_id) DO UPDATE SET
			transport = EXCLUDED.transport,
			encoder = EXCLUDED.encoder,
			max_concurrent = EXCLUDED.max_concurrent,
			active_job_id = CASE WHEN EXCLUDED.active_job_id != '' THEN EXCLUDED.active_job_id ELSE workers.active_job_id END,
			last_seen_at = EXCLUDED.last_seen_at
	`, w.NodeID, w.Transport, w.Encoder, w.MaxConcurrent, w.ActiveJobID, now.UnixNano())
	return err
}

func (s *PostgresStore) ListWorkers(ctx context.Context) ([]Worker, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT node_id, transport, encoder, max_concurrent, active_job_id, last_seen_at
		FROM workers ORDER BY node_id ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Worker, 0)
	for rows.Next() {
		var w Worker
		var seenNano int64
		if err := rows.Scan(&w.NodeID, &w.Transport, &w.Encoder, &w.MaxConcurrent, &w.ActiveJobID, &seenNano); err != nil {
			return nil, err
		}
		w.LastSeenAt = time.Unix(0, seenNano).UTC()
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s *PostgresStore) Stats(ctx context.Context) (Stats, error) {
	st := Stats{ByState: make(map[JobState]int)}
	rows, err := s.db.QueryContext(ctx, `SELECT state, COUNT(*) FROM jobs GROUP BY state`)
	if err != nil {
		return st, err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var cnt int
		if err := rows.Scan(&state, &cnt); err != nil {
			return st, err
		}
		st.ByState[JobState(state)] = cnt
		st.TotalJobs += cnt
	}
	if err := rows.Err(); err != nil {
		return st, err
	}

	_ = s.db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(orig_size_bytes), 0), COALESCE(SUM(new_size_bytes), 0)
		FROM jobs WHERE state = $1
	`, string(StateDone)).Scan(&st.TotalOrigBytes, &st.TotalNewBytes)
	if st.TotalOrigBytes > st.TotalNewBytes {
		st.TotalSaved = st.TotalOrigBytes - st.TotalNewBytes
	}

	cutoff := time.Now().UTC().Add(-2 * time.Minute).UnixNano()
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM workers WHERE last_seen_at >= $1`, cutoff).Scan(&st.ActiveWorkers)
	return st, nil
}
