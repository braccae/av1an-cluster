package metrics

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"av1an-cluster/internal/store"
)

type stubStats struct {
	st store.Stats
}

func (s stubStats) Stats(context.Context) (store.Stats, error) {
	return s.st, nil
}

func TestRegistryWritePrometheusAndConcurrency(t *testing.T) {
	reg := NewRegistry()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg.IncLeaseClaimed()
			reg.IncUploadCompleted()
			reg.IncUploadFailed()
			reg.IncHookStatus(store.HookSent)
			reg.IncHookStatus(store.HookFailed)
			reg.IncHookStatus(store.HookSkipped)
		}()
	}
	wg.Wait()

	var buf bytes.Buffer
	st := store.Stats{
		ByState: map[store.JobState]int{
			store.StateQueued: 3,
			store.StateDone:   5,
		},
		ActiveWorkers:  2,
		TotalOrigBytes: 10000,
		TotalNewBytes:  4000,
		TotalSaved:     6000,
	}
	if err := reg.WritePrometheus(&buf, st); err != nil {
		t.Fatalf("WritePrometheus: %v", err)
	}
	out := buf.String()
	wantSubstrings := []string{
		`av1an_cluster_jobs_total{state="queued"} 3`,
		`av1an_cluster_jobs_total{state="done"} 5`,
		`av1an_cluster_workers_active 2`,
		`av1an_cluster_bytes_saved_total 6000`,
		`av1an_cluster_leases_claimed_total 8`,
		`av1an_cluster_uploads_completed_total 8`,
		`av1an_cluster_uploads_failed_total 8`,
		`av1an_cluster_hooks_dispatched_total{status="sent"} 8`,
		`av1an_cluster_hooks_dispatched_total{status="failed"} 8`,
		`av1an_cluster_hooks_dispatched_total{status="skipped"} 8`,
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in metrics output:\n%s", want, out)
		}
	}
}

func TestHandlerContentTypeAndMethod(t *testing.T) {
	reg := NewRegistry()
	h := reg.Handler(stubStats{st: store.Stats{ByState: map[store.JobState]int{}}})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != ContentType {
		t.Fatalf("unexpected Content-Type %q", got)
	}

	recPost := httptest.NewRecorder()
	h.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if recPost.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST, got %d", recPost.Code)
	}
}
