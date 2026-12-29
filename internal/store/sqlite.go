package store

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS jobs (
	id TEXT PRIMARY KEY,
	src_path TEXT NOT NULL UNIQUE,
	dst_path TEXT NOT NULL,
	state TEXT NOT NULL,
	lease_token TEXT NOT NULL DEFAULT '',
	worker_id TEXT NOT NULL DEFAULT '',
	lease_expires_at INTEGER NOT NULL DEFAULT 0,
	scene_current INTEGER NOT NULL DEFAULT 0,
	scene_total INTEGER NOT NULL DEFAULT 0,
	orig_size_bytes INTEGER NOT NULL DEFAULT 0,
	new_size_bytes INTEGER NOT NULL DEFAULT 0,
	attempts INTEGER NOT NULL DEFAULT 0,
	error_log TEXT NOT NULL DEFAULT '',
	hook_status TEXT NOT NULL DEFAULT 'pending',
	hook_error TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	updated_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_jobs_state_expires ON jobs(state, lease_expires_at);

CREATE TABLE IF NOT EXISTS workers (
	node_id TEXT PRIMARY KEY,
	transport TEXT NOT NULL,
	encoder TEXT NOT NULL,
	max_concurrent INTEGER NOT NULL DEFAULT 1,
	active_job_id TEXT NOT NULL DEFAULT '',
	last_seen_at INTEGER NOT NULL
);
`

type SQLiteStore struct {
	db *sql.DB
}

func OpenSQLite(dsn string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// SQLite handles concurrent readers best with WAL and single writer pool.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("configure sqlite pragmas: %w", err)
	}
	if _, err := db.Exec(sqliteSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init schema: %w", err)
	}
	return &SQLiteStore{db: db}, nil
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) Enqueue(ctx context.Context, srcPath, dstPath string, origSize int64) (*Job, error) {
	now := time.Now().UTC()
	id := uuid.NewString()
	if dstPath == "" {
		dstPath = srcPath
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO jobs (id, src_path, dst_path, state, orig_size_bytes, hook_status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`, id, srcPath, dstPath, string(StateQueued), origSize, string(HookPending), now.UnixNano(), now.UnixNano())
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE") {
			return nil, ErrDuplicate
		}
		return nil, err
	}
	return s.GetJob(ctx, id)
}

func (s *SQLiteStore) GetJob(ctx context.Context, id string) (*Job, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT id, src_path, dst_path, state, lease_token, worker_id, lease_expires_at,
		       scene_current, scene_total, orig_size_bytes, new_size_bytes, attempts,
		       error_log, hook_status, hook_error, created_at, updated_at
		FROM jobs WHERE id = ?
	`, id)
	j, err := scanJob(row)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return j, err
}

func (s *SQLiteStore) ListJobs(ctx context.Context, filter ListFilter) ([]Job, int, error) {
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
	if filter.State != "" {
		where = "WHERE state = ?"
		args = append(args, string(filter.State))
	}

	var total int
	if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM jobs "+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	query := `
		SELECT id, src_path, dst_path, state, lease_token, worker_id, lease_expires_at,
		       scene_current, scene_total, orig_size_bytes, new_size_bytes, attempts,
		       error_log, hook_status, hook_error, created_at, updated_at
		FROM jobs ` + where + ` ORDER BY created_at DESC LIMIT ? OFFSET ?`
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

func (s *SQLiteStore) Lease(ctx context.Context, workerID string, ttl time.Duration) (*Lease, error) {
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
		WHERE state = ? OR (state = ? AND lease_expires_at > 0 AND lease_expires_at < ?)
		ORDER BY created_at ASC LIMIT 1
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
		SET state = ?, lease_token = ?, worker_id = ?, lease_expires_at = ?,
		    attempts = attempts + 1, updated_at = ?
		WHERE id = ?
	`, string(StateEncoding), token, workerID, expires.UnixNano(), nowNano, id)
	if err != nil {
		return nil, err
	}
	_, _ = tx.ExecContext(ctx, `
		UPDATE workers SET active_job_id = ?, last_seen_at = ? WHERE node_id = ?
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

func (s *SQLiteStore) Heartbeat(ctx context.Context, jobID, leaseToken string, ttl time.Duration, sceneCurrent, sceneTotal int) error {
	now := time.Now().UTC()
	expires := now.Add(ttl)
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET lease_expires_at = ?, scene_current = ?, scene_total = ?, updated_at = ?
		WHERE id = ? AND lease_token = ? AND state IN (?, ?, ?)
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

func (s *SQLiteStore) TransitionFenced(ctx context.Context, jobID, leaseToken string, next JobState) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET state = ?, updated_at = ?
		WHERE id = ? AND lease_token = ?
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

func (s *SQLiteStore) Commit(ctx context.Context, jobID, leaseToken, dstPath string, origSize, newSize int64) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = ?, dst_path = ?, orig_size_bytes = CASE WHEN ? > 0 THEN ? ELSE orig_size_bytes END,
		    new_size_bytes = ?, lease_token = '', lease_expires_at = 0, updated_at = ?
		WHERE id = ? AND lease_token = ? AND state IN (?, ?, ?, ?)
	`, string(StateDone), dstPath, origSize, origSize, newSize, now,
		jobID, leaseToken, string(StateEncoding), string(StateVerifying), string(StateSwapping), string(StateNotifying))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = ?`, jobID)
	return nil
}

func (s *SQLiteStore) Fail(ctx context.Context, jobID, leaseToken, errLog string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = ?, error_log = ?, lease_token = '', lease_expires_at = 0, updated_at = ?
		WHERE id = ? AND lease_token = ?
	`, string(StateFailed), errLog, now, jobID, leaseToken)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrStaleLease
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = ?`, jobID)
	return nil
}

func (s *SQLiteStore) Retry(ctx context.Context, jobID string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = ?, lease_token = '', worker_id = '', lease_expires_at = 0,
		    error_log = '', hook_status = ?, hook_error = '', updated_at = ?
		WHERE id = ? AND state IN (?, ?)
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

func (s *SQLiteStore) Cancel(ctx context.Context, jobID string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET state = ?, lease_token = '', lease_expires_at = 0, updated_at = ?
		WHERE id = ? AND state IN (?, ?)
	`, string(StateCancelled), now, jobID, string(StateQueued), string(StateEncoding))
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrInvalidMove
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE workers SET active_job_id = '' WHERE active_job_id = ?`, jobID)
	return nil
}

func (s *SQLiteStore) UpdateHookStatus(ctx context.Context, jobID string, status HookStatus, hookErr string) error {
	now := time.Now().UTC().UnixNano()
	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs SET hook_status = ?, hook_error = ?, updated_at = ? WHERE id = ?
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

func (s *SQLiteStore) UpsertWorker(ctx context.Context, w Worker) error {
	now := w.LastSeenAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workers (node_id, transport, encoder, max_concurrent, active_job_id, last_seen_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON CONFLICT(node_id) DO UPDATE SET
			transport = excluded.transport,
			encoder = excluded.encoder,
			max_concurrent = excluded.max_concurrent,
			active_job_id = CASE WHEN excluded.active_job_id != '' THEN excluded.active_job_id ELSE workers.active_job_id END,
			last_seen_at = excluded.last_seen_at
	`, w.NodeID, w.Transport, w.Encoder, w.MaxConcurrent, w.ActiveJobID, now.UnixNano())
	return err
}

func (s *SQLiteStore) ListWorkers(ctx context.Context) ([]Worker, error) {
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

func (s *SQLiteStore) Stats(ctx context.Context) (Stats, error) {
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
		FROM jobs WHERE state = ?
	`, string(StateDone)).Scan(&st.TotalOrigBytes, &st.TotalNewBytes)
	if st.TotalOrigBytes > st.TotalNewBytes {
		st.TotalSaved = st.TotalOrigBytes - st.TotalNewBytes
	}

	cutoff := time.Now().UTC().Add(-2 * time.Minute).UnixNano()
	_ = s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM workers WHERE last_seen_at >= ?`, cutoff).Scan(&st.ActiveWorkers)
	return st, nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanJob(row scanner) (*Job, error) {
	var j Job
	var state, hookStatus string
	var expNano, createdNano, updatedNano int64
	err := row.Scan(
		&j.ID, &j.SrcPath, &j.DstPath, &state, &j.LeaseToken, &j.WorkerID, &expNano,
		&j.SceneCurrent, &j.SceneTotal, &j.OrigSizeBytes, &j.NewSizeBytes, &j.Attempts,
		&j.ErrorLog, &hookStatus, &j.HookError, &createdNano, &updatedNano,
	)
	if err != nil {
		return nil, err
	}
	j.State = JobState(state)
	j.HookStatus = HookStatus(hookStatus)
	if expNano > 0 {
		t := time.Unix(0, expNano).UTC()
		j.LeaseExpiresAt = &t
	}
	j.CreatedAt = time.Unix(0, createdNano).UTC()
	j.UpdatedAt = time.Unix(0, updatedNano).UTC()
	return &j, nil
}
