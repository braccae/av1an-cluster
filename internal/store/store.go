package store

import (
	"context"
	"errors"
	"time"
)

var (
	ErrNotFound    = errors.New("not found")
	ErrStaleLease  = errors.New("stale or invalid lease token")
	ErrDuplicate   = errors.New("job already exists for source path")
	ErrInvalidMove = errors.New("invalid job state transition")
)

type JobState string

const (
	StateQueued    JobState = "queued"
	StateEncoding  JobState = "encoding"
	StateVerifying JobState = "verifying"
	StateSwapping  JobState = "swapping"
	StateNotifying JobState = "notifying"
	StateDone      JobState = "done"
	StateFailed    JobState = "failed"
	StateCancelled JobState = "cancelled"
)

type HookStatus string

const (
	HookPending HookStatus = "pending"
	HookSent    HookStatus = "sent"
	HookFailed  HookStatus = "failed"
	HookSkipped HookStatus = "skipped"
)

type Job struct {
	ID             string     `json:"id"`
	SrcPath        string     `json:"src_path"`
	DstPath        string     `json:"dst_path"`
	State          JobState   `json:"state"`
	LeaseToken     string     `json:"-"`
	WorkerID       string     `json:"worker_id,omitempty"`
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
	SceneCurrent   int        `json:"scene_current"`
	SceneTotal     int        `json:"scene_total"`
	OrigSizeBytes  int64      `json:"orig_size_bytes"`
	NewSizeBytes   int64      `json:"new_size_bytes"`
	Attempts       int        `json:"attempts"`
	ErrorLog       string     `json:"error_log,omitempty"`
	HookStatus     HookStatus `json:"hook_status"`
	HookError      string     `json:"hook_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

type Lease struct {
	JobID      string    `json:"job_id"`
	SrcPath    string    `json:"src_path"`
	DstPath    string    `json:"dst_path"`
	LeaseToken string    `json:"lease_token"`
	ExpiresAt  time.Time `json:"expires_at"`
}

type Worker struct {
	NodeID        string    `json:"node_id"`
	Transport     string    `json:"transport"`
	Encoder       string    `json:"encoder"`
	MaxConcurrent int       `json:"max_concurrent"`
	ActiveJobID   string    `json:"active_job_id,omitempty"`
	LastSeenAt    time.Time `json:"last_seen_at"`
}

type ListFilter struct {
	State  JobState
	Limit  int
	Offset int
}

type Stats struct {
	ByState        map[JobState]int `json:"by_state"`
	TotalJobs      int              `json:"total_jobs"`
	ActiveWorkers  int              `json:"active_workers"`
	TotalOrigBytes int64            `json:"total_orig_bytes"`
	TotalNewBytes  int64            `json:"total_new_bytes"`
	TotalSaved     int64            `json:"total_saved_bytes"`
}

// Store defines the persistence contract so SQLite, Postgres, or other backends can be plugged in.
type Store interface {
	Enqueue(ctx context.Context, srcPath, dstPath string, origSize int64) (*Job, error)
	GetJob(ctx context.Context, id string) (*Job, error)
	ListJobs(ctx context.Context, filter ListFilter) ([]Job, int, error)
	Lease(ctx context.Context, workerID string, ttl time.Duration) (*Lease, error)
	Heartbeat(ctx context.Context, jobID, leaseToken string, ttl time.Duration, sceneCurrent, sceneTotal int) error
	TransitionFenced(ctx context.Context, jobID, leaseToken string, next JobState) error
	Commit(ctx context.Context, jobID, leaseToken, dstPath string, origSize, newSize int64) error
	Fail(ctx context.Context, jobID, leaseToken, errLog string) error
	Retry(ctx context.Context, jobID string) error
	Cancel(ctx context.Context, jobID string) error
	UpdateHookStatus(ctx context.Context, jobID string, status HookStatus, hookErr string) error
	UpsertWorker(ctx context.Context, w Worker) error
	ListWorkers(ctx context.Context) ([]Worker, error)
	Stats(ctx context.Context) (Stats, error)
	Close() error
}
