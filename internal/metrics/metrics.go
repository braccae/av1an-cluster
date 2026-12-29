package metrics

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"av1an-cluster/internal/store"
)

const ContentType = "text/plain; version=0.0.4; charset=utf-8"

var orderedStates = []store.JobState{
	store.StateQueued,
	store.StateEncoding,
	store.StateVerifying,
	store.StateSwapping,
	store.StateNotifying,
	store.StateDone,
	store.StateFailed,
	store.StateCancelled,
}

// Registry tracks cluster telemetry counters and renders Prometheus exposition format.
type Registry struct {
	startedAt time.Time

	leasesClaimed    atomic.Int64
	uploadsCompleted atomic.Int64
	uploadsFailed    atomic.Int64
	hooksSent        atomic.Int64
	hooksFailed      atomic.Int64
	hooksSkipped     atomic.Int64
}

func NewRegistry() *Registry {
	return &Registry{startedAt: time.Now()}
}

func (r *Registry) IncLeaseClaimed()    { r.leasesClaimed.Add(1) }
func (r *Registry) IncUploadCompleted() { r.uploadsCompleted.Add(1) }
func (r *Registry) IncUploadFailed()    { r.uploadsFailed.Add(1) }

func (r *Registry) IncHookStatus(status store.HookStatus) {
	switch status {
	case store.HookSent:
		r.hooksSent.Add(1)
	case store.HookFailed:
		r.hooksFailed.Add(1)
	case store.HookSkipped:
		r.hooksSkipped.Add(1)
	}
}

func (r *Registry) WritePrometheus(w io.Writer, st store.Stats) error {
	_, err := fmt.Fprintf(w, "# HELP av1an_cluster_jobs_total Current number of transcoding jobs by state.\n")
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "# TYPE av1an_cluster_jobs_total gauge\n"); err != nil {
		return err
	}
	for _, state := range orderedStates {
		if _, err := fmt.Fprintf(w, "av1an_cluster_jobs_total{state=%q} %d\n", string(state), st.ByState[state]); err != nil {
			return err
		}
	}

	lines := []string{
		"# HELP av1an_cluster_workers_active Number of workers seen within the last 2 minutes.",
		"# TYPE av1an_cluster_workers_active gauge",
		fmt.Sprintf("av1an_cluster_workers_active %d", st.ActiveWorkers),

		"# HELP av1an_cluster_bytes_original_total Total original bytes across completed jobs.",
		"# TYPE av1an_cluster_bytes_original_total gauge",
		fmt.Sprintf("av1an_cluster_bytes_original_total %d", st.TotalOrigBytes),

		"# HELP av1an_cluster_bytes_encoded_total Total encoded bytes across completed jobs.",
		"# TYPE av1an_cluster_bytes_encoded_total gauge",
		fmt.Sprintf("av1an_cluster_bytes_encoded_total %d", st.TotalNewBytes),

		"# HELP av1an_cluster_bytes_saved_total Total storage bytes saved across completed jobs.",
		"# TYPE av1an_cluster_bytes_saved_total gauge",
		fmt.Sprintf("av1an_cluster_bytes_saved_total %d", st.TotalSaved),

		"# HELP av1an_cluster_leases_claimed_total Total worker job leases granted since server start.",
		"# TYPE av1an_cluster_leases_claimed_total counter",
		fmt.Sprintf("av1an_cluster_leases_claimed_total %d", r.leasesClaimed.Load()),

		"# HELP av1an_cluster_uploads_completed_total Total verified job uploads/commits completed.",
		"# TYPE av1an_cluster_uploads_completed_total counter",
		fmt.Sprintf("av1an_cluster_uploads_completed_total %d", r.uploadsCompleted.Load()),

		"# HELP av1an_cluster_uploads_failed_total Total failed job uploads or verification rejections.",
		"# TYPE av1an_cluster_uploads_failed_total counter",
		fmt.Sprintf("av1an_cluster_uploads_failed_total %d", r.uploadsFailed.Load()),

		"# HELP av1an_cluster_hooks_dispatched_total Total post-job hook outcomes by status.",
		"# TYPE av1an_cluster_hooks_dispatched_total counter",
		fmt.Sprintf("av1an_cluster_hooks_dispatched_total{status=\"sent\"} %d", r.hooksSent.Load()),
		fmt.Sprintf("av1an_cluster_hooks_dispatched_total{status=\"failed\"} %d", r.hooksFailed.Load()),
		fmt.Sprintf("av1an_cluster_hooks_dispatched_total{status=\"skipped\"} %d", r.hooksSkipped.Load()),

		"# HELP av1an_cluster_uptime_seconds Seconds since the server process started.",
		"# TYPE av1an_cluster_uptime_seconds gauge",
		fmt.Sprintf("av1an_cluster_uptime_seconds %.3f", time.Since(r.startedAt).Seconds()),
	}

	for _, line := range lines {
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
	}
	return nil
}

type StatsProvider interface {
	Stats(ctx context.Context) (store.Stats, error)
}

func (r *Registry) Handler(provider StatsProvider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		st, err := provider.Stats(req.Context())
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", ContentType)
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodHead {
			return
		}
		_ = r.WritePrometheus(w, st)
	})
}
