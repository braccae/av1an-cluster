package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openTestStore(t *testing.T) *SQLiteStore {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "test.db")
	st, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestEnqueueDuplicateAndGet(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	job, err := st.Enqueue(ctx, "/media/movie.mkv", "/media/movie.AV1.mkv", 1000)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if job.State != StateQueued || job.HookStatus != HookPending || job.OrigSizeBytes != 1000 {
		t.Fatalf("unexpected job fields: %+v", job)
	}

	if _, err := st.Enqueue(ctx, "/media/movie.mkv", "", 1000); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected ErrDuplicate, got %v", err)
	}

	got, err := st.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.SrcPath != "/media/movie.mkv" || got.DstPath != "/media/movie.AV1.mkv" {
		t.Fatalf("unexpected job from GetJob: %+v", got)
	}

	if _, err := st.GetJob(ctx, "missing-id"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestLeaseFencingHeartbeatAndCommit(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.UpsertWorker(ctx, Worker{
		NodeID:        "node-a",
		Transport:     "http",
		Encoder:       "svt-av1",
		MaxConcurrent: 1,
	}); err != nil {
		t.Fatalf("UpsertWorker: %v", err)
	}

	job, err := st.Enqueue(ctx, "/media/a.mkv", "/media/a.AV1.mkv", 2000)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Lease with very short TTL to test expiration takeover.
	l1, err := st.Lease(ctx, "node-a", 40*time.Millisecond)
	if err != nil || l1 == nil {
		t.Fatalf("Lease 1: lease=%v err=%v", l1, err)
	}
	if l1.JobID != job.ID || l1.LeaseToken == "" {
		t.Fatalf("unexpected lease 1: %+v", l1)
	}

	// No more jobs available while l1 is active.
	lNone, err := st.Lease(ctx, "node-b", time.Minute)
	if err != nil || lNone != nil {
		t.Fatalf("expected nil lease while active, got lease=%v err=%v", lNone, err)
	}

	// Heartbeat with wrong token must fail.
	if err := st.Heartbeat(ctx, job.ID, "wrong-token", time.Minute, 1, 10); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease on bad token, got %v", err)
	}

	// Wait for l1 to expire, then node-b takes over.
	time.Sleep(60 * time.Millisecond)
	l2, err := st.Lease(ctx, "node-b", time.Minute)
	if err != nil || l2 == nil {
		t.Fatalf("Lease 2 takeover: lease=%v err=%v", l2, err)
	}
	if l2.LeaseToken == l1.LeaseToken {
		t.Fatalf("expected new lease token on takeover")
	}

	// Stale l1 cannot heartbeat, transition, or commit.
	if err := st.Heartbeat(ctx, job.ID, l1.LeaseToken, time.Minute, 2, 10); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease for stale heartbeat, got %v", err)
	}
	if err := st.TransitionFenced(ctx, job.ID, l1.LeaseToken, StateVerifying); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease for stale transition, got %v", err)
	}
	if err := st.Commit(ctx, job.ID, l1.LeaseToken, "/media/a.AV1.mkv", 2000, 900); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("expected ErrStaleLease for stale commit, got %v", err)
	}

	// Valid l2 heartbeat, transition, and commit succeed.
	if err := st.Heartbeat(ctx, job.ID, l2.LeaseToken, time.Minute, 5, 10); err != nil {
		t.Fatalf("valid Heartbeat: %v", err)
	}
	if err := st.TransitionFenced(ctx, job.ID, l2.LeaseToken, StateVerifying); err != nil {
		t.Fatalf("valid TransitionFenced: %v", err)
	}
	if err := st.Commit(ctx, job.ID, l2.LeaseToken, "/media/a.AV1.mkv", 2000, 800); err != nil {
		t.Fatalf("valid Commit: %v", err)
	}

	done, err := st.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob done: %v", err)
	}
	if done.State != StateDone || done.Attempts != 2 || done.SceneCurrent != 5 || done.SceneTotal != 10 || done.NewSizeBytes != 800 {
		t.Fatalf("unexpected committed job: %+v", done)
	}

	// Stats should report saved bytes and active worker.
	stats, err := st.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if stats.ByState[StateDone] != 1 || stats.TotalSaved != 1200 || stats.ActiveWorkers != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestFailRetryCancelAndPagination(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	j1, _ := st.Enqueue(ctx, "/media/1.mkv", "/media/1.AV1.mkv", 100)
	j2, _ := st.Enqueue(ctx, "/media/2.mkv", "/media/2.AV1.mkv", 200)
	_, _ = st.Enqueue(ctx, "/media/3.mkv", "/media/3.AV1.mkv", 300)

	// Lease and fail j1.
	l1, err := st.Lease(ctx, "w1", time.Minute)
	if err != nil || l1 == nil || l1.JobID != j1.ID {
		t.Fatalf("expected lease for j1, got %+v err=%v", l1, err)
	}
	if err := st.Fail(ctx, j1.ID, l1.LeaseToken, "boom"); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	// Retry j1 moves it back to queued.
	if err := st.Retry(ctx, j1.ID); err != nil {
		t.Fatalf("Retry: %v", err)
	}
	got1, _ := st.GetJob(ctx, j1.ID)
	if got1.State != StateQueued || got1.ErrorLog != "" {
		t.Fatalf("expected queued after retry, got %+v", got1)
	}

	// Cancel j2.
	if err := st.Cancel(ctx, j2.ID); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	// Cancelling an already cancelled job returns ErrInvalidMove.
	if err := st.Cancel(ctx, j2.ID); !errors.Is(err, ErrInvalidMove) {
		t.Fatalf("expected ErrInvalidMove on second cancel, got %v", err)
	}

	// UpdateHookStatus works and rejects missing jobs.
	if err := st.UpdateHookStatus(ctx, j1.ID, HookSent, ""); err != nil {
		t.Fatalf("UpdateHookStatus: %v", err)
	}
	if err := st.UpdateHookStatus(ctx, "nope", HookFailed, "err"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// ListJobs pagination and filtering.
	page, total, err := st.ListJobs(ctx, ListFilter{Limit: 2, Offset: 0})
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if total != 3 || len(page) != 2 {
		t.Fatalf("expected total=3 len=2, got total=%d len=%d", total, len(page))
	}

	cancelled, totalCancelled, err := st.ListJobs(ctx, ListFilter{State: StateCancelled, Limit: 10})
	if err != nil {
		t.Fatalf("ListJobs filtered: %v", err)
	}
	if totalCancelled != 1 || len(cancelled) != 1 || cancelled[0].ID != j2.ID {
		t.Fatalf("unexpected cancelled list: total=%d items=%+v", totalCancelled, cancelled)
	}
}
