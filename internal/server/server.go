package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"av1an-cluster/internal/config"
	"av1an-cluster/internal/events"
	"av1an-cluster/internal/hooks"
	"av1an-cluster/internal/metrics"
	"av1an-cluster/internal/probe"
	"av1an-cluster/internal/store"
	"av1an-cluster/internal/web"
)

var videoExts = map[string]bool{
	".mkv": true, ".mp4": true, ".mov": true, ".avi": true, ".m4v": true, ".webm": true,
}

type Server struct {
	cfg        config.Config
	store      store.Store
	prober     probe.Prober
	dispatcher *hooks.Dispatcher
	metrics    *metrics.Registry
	uploadSem  chan struct{}
	mux        *http.ServeMux

	busMu sync.RWMutex
	bus   events.Bus
}

func New(cfg config.Config, st store.Store, prober probe.Prober, disp *hooks.Dispatcher) *Server {
	if prober == nil {
		prober = probe.NewFFProber()
	}
	if disp == nil {
		disp = hooks.NewDispatcher(cfg.Hooks, nil)
	}
	maxUp := cfg.Server.MaxConcurrentUploads
	if maxUp <= 0 {
		maxUp = 2
	}
	s := &Server{
		cfg:        cfg,
		store:      st,
		prober:     prober,
		dispatcher: disp,
		metrics:    metrics.NewRegistry(),
		uploadSem:  make(chan struct{}, maxUp),
		mux:        http.NewServeMux(),
		bus:        events.NewMemoryBus(),
	}
	s.routes()
	return s
}

func (s *Server) SetEventBus(bus events.Bus) {
	if bus == nil {
		return
	}
	s.busMu.Lock()
	s.bus = bus
	s.busMu.Unlock()
}

func (s *Server) eventBus() events.Bus {
	s.busMu.RLock()
	b := s.bus
	s.busMu.RUnlock()
	return b
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	// Worker API (bearer-protected when AuthToken is configured)
	s.mux.Handle("/v1/workers/register", s.auth(http.HandlerFunc(s.handleRegisterWorker)))
	s.mux.Handle("/v1/leases", s.auth(http.HandlerFunc(s.handleLease)))
	s.mux.Handle("/v1/leases/", s.auth(http.HandlerFunc(s.handleLeaseSub)))
	s.mux.Handle("/v1/jobs/", s.auth(http.HandlerFunc(s.handleJobSub)))

	// Dashboard / Management API
	s.mux.HandleFunc("/api/stats", s.handleStats)
	s.mux.HandleFunc("/api/workers", s.handleListWorkers)
	s.mux.HandleFunc("/api/jobs", s.handleJobs)
	s.mux.HandleFunc("/api/jobs/", s.handleJobAction)
	s.mux.HandleFunc("/api/scan", s.handleScan)
	s.mux.HandleFunc("/api/config", s.handleConfig)
	s.mux.HandleFunc("/api/events", s.handleSSE)
	s.mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	if s.cfg.Server.MetricsEnabled {
		s.mux.Handle("/metrics", s.metrics.Handler(s.store))
	}

	// Embedded WebUI
	s.mux.Handle("/", web.Handler())
}

func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.Server.AuthToken != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if got != s.cfg.Server.AuthToken {
				writeError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) broadcast(msg string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = s.eventBus().Publish(ctx, msg)
}

func (s *Server) handleSSE(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch, unsub, err := s.eventBus().Subscribe(r.Context())
	if err != nil {
		http.Error(w, "event bus unavailable", http.StatusServiceUnavailable)
		return
	}
	defer unsub()

	_, _ = fmt.Fprintf(w, "data: connected\n\n")
	flusher.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			_, _ = fmt.Fprintf(w, "data: %s\n\n", msg)
			flusher.Flush()
		}
	}
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	st, err := s.store.Stats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.store.ListWorkers(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, workers)
}

func (s *Server) handleConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.cfg.Sanitized())
}

func (s *Server) handleJobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		state := store.JobState(r.URL.Query().Get("state"))
		jobs, total, err := s.store.ListJobs(r.Context(), store.ListFilter{
			State:  state,
			Limit:  limit,
			Offset: offset,
		})
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs, "total": total})
	case http.MethodPost:
		var req struct {
			SrcPath string `json:"src_path"`
			DstPath string `json:"dst_path"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.SrcPath) == "" {
			writeError(w, http.StatusBadRequest, "src_path is required")
			return
		}
		var origSize int64
		if st, err := os.Stat(req.SrcPath); err == nil {
			origSize = st.Size()
		}
		job, err := s.store.Enqueue(r.Context(), req.SrcPath, req.DstPath, origSize)
		if errors.Is(err, store.ErrDuplicate) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.broadcast("job_enqueued")
		writeJSON(w, http.StatusCreated, job)
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (s *Server) handleJobAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/jobs/"), "/")
	if len(parts) != 2 {
		writeError(w, http.StatusNotFound, "invalid job action path")
		return
	}
	jobID, action := parts[0], parts[1]
	var err error
	switch action {
	case "retry":
		err = s.store.Retry(r.Context(), jobID)
	case "cancel":
		err = s.store.Cancel(r.Context(), jobID)
	default:
		writeError(w, http.StatusNotFound, "unknown action")
		return
	}
	if err != nil {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	s.broadcast("job_" + action)
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleScan(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	added := 0
	skipped := 0
	for _, root := range s.cfg.Server.MediaRoots {
		_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			ext := strings.ToLower(filepath.Ext(path))
			if !videoExts[ext] {
				return nil
			}
			info, err := s.prober.Probe(r.Context(), path)
			if err == nil && strings.EqualFold(info.VideoCodec, "av1") {
				skipped++
				return nil
			}
			var size int64
			if st, err := d.Info(); err == nil {
				size = st.Size()
			}
			if _, err := s.store.Enqueue(r.Context(), path, deriveAV1Path(path), size); err == nil {
				added++
			} else {
				skipped++
			}
			return nil
		})
	}
	s.broadcast("scan_complete")
	writeJSON(w, http.StatusOK, map[string]int{"added": added, "skipped": skipped})
}

func (s *Server) handleRegisterWorker(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req store.Worker
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.NodeID == "" {
		writeError(w, http.StatusBadRequest, "node_id required")
		return
	}
	req.LastSeenAt = time.Now().UTC()
	if err := s.store.UpsertWorker(r.Context(), req); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.broadcast("worker_registered")
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleLease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var req struct {
		NodeID string `json:"node_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.NodeID == "" {
		writeError(w, http.StatusBadRequest, "node_id required")
		return
	}
	lease, err := s.store.Lease(r.Context(), req.NodeID, s.cfg.Server.LeaseTTL())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if lease == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	s.metrics.IncLeaseClaimed()
	s.broadcast("job_leased")
	writeJSON(w, http.StatusOK, lease)
}

func (s *Server) handleLeaseSub(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/leases/"), "/")
	if len(parts) != 2 {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	jobID, action := parts[0], parts[1]
	token := r.Header.Get("X-Lease-Token")

	switch action {
	case "heartbeat":
		var req struct {
			LeaseToken   string `json:"lease_token"`
			SceneCurrent int    `json:"scene_current"`
			SceneTotal   int    `json:"scene_total"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if token == "" {
			token = req.LeaseToken
		}
		if err := s.store.Heartbeat(r.Context(), jobID, token, s.cfg.Server.LeaseTTL(), req.SceneCurrent, req.SceneTotal); err != nil {
			if errors.Is(err, store.ErrStaleLease) {
				writeError(w, http.StatusConflict, err.Error())
				return
			}
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		s.broadcast("job_progress")
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	case "fail":
		var req struct {
			LeaseToken string `json:"lease_token"`
			Error      string `json:"error"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if token == "" {
			token = req.LeaseToken
		}
		if err := s.store.Fail(r.Context(), jobID, token, req.Error); err != nil {
			if errors.Is(err, store.ErrStaleLease) {
				writeError(w, http.StatusConflict, err.Error())
				return
			}
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		job, _ := s.store.GetJob(r.Context(), jobID)
		if job != nil {
			go s.runHooks(job, hooks.EventFailed, req.Error)
		}
		s.broadcast("job_failed")
		writeJSON(w, http.StatusOK, map[string]string{"status": "failed"})
	default:
		writeError(w, http.StatusNotFound, "unknown lease action")
	}
}

func (s *Server) handleJobSub(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/v1/jobs/"), "/")
	if len(parts) != 2 {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	jobID, action := parts[0], parts[1]

	switch action {
	case "source":
		if r.Method != http.MethodGet {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		job, err := s.store.GetJob(r.Context(), jobID)
		if err != nil {
			writeError(w, http.StatusNotFound, "job not found")
			return
		}
		f, err := os.Open(job.SrcPath)
		if err != nil {
			writeError(w, http.StatusNotFound, "source file not accessible")
			return
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		http.ServeContent(w, r, filepath.Base(job.SrcPath), st.ModTime(), f)

	case "output":
		if r.Method != http.MethodPut {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		token := r.Header.Get("X-Lease-Token")
		if token == "" {
			writeError(w, http.StatusBadRequest, "X-Lease-Token required")
			return
		}
		// Backpressure on concurrent uploads
		select {
		case s.uploadSem <- struct{}{}:
			defer func() { <-s.uploadSem }()
		case <-r.Context().Done():
			writeError(w, http.StatusRequestTimeout, "cancelled")
			return
		}
		if err := s.store.TransitionFenced(r.Context(), jobID, token, store.StateVerifying); err != nil {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		stagedPath, err := s.receiveUpload(jobID, r.Body, r.Header.Get("X-Content-SHA256"))
		if err != nil {
			s.metrics.IncUploadFailed()
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := s.verifySwapCommit(r.Context(), jobID, token, stagedPath); err != nil {
			s.metrics.IncUploadFailed()
			_ = os.Remove(stagedPath)
			writeError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		s.metrics.IncUploadCompleted()
		writeJSON(w, http.StatusOK, map[string]string{"status": "done"})

	case "commit-local":
		if r.Method != http.MethodPost {
			writeError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		token := r.Header.Get("X-Lease-Token")
		var req struct {
			StagedPath string `json:"staged_path"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.StagedPath == "" {
			writeError(w, http.StatusBadRequest, "staged_path required")
			return
		}
		if err := s.store.TransitionFenced(r.Context(), jobID, token, store.StateVerifying); err != nil {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if err := s.verifySwapCommit(r.Context(), jobID, token, req.StagedPath); err != nil {
			s.metrics.IncUploadFailed()
			writeError(w, http.StatusUnprocessableEntity, err.Error())
			return
		}
		s.metrics.IncUploadCompleted()
		writeJSON(w, http.StatusOK, map[string]string{"status": "done"})
	default:
		writeError(w, http.StatusNotFound, "not found")
	}
}

func (s *Server) receiveUpload(jobID string, body io.Reader, expectedSHA string) (string, error) {
	if err := os.MkdirAll(s.cfg.Server.StagingDir, 0o755); err != nil {
		return "", err
	}
	staged := filepath.Join(s.cfg.Server.StagingDir, jobID+".tmp")
	f, err := os.Create(staged)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, copyErr := io.Copy(io.MultiWriter(f, h), body)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(staged)
		return "", copyErr
	}
	if closeErr != nil {
		_ = os.Remove(staged)
		return "", closeErr
	}
	if expectedSHA != "" {
		got := hex.EncodeToString(h.Sum(nil))
		if !strings.EqualFold(got, expectedSHA) {
			_ = os.Remove(staged)
			return "", fmt.Errorf("sha256 mismatch: expected %s got %s", expectedSHA, got)
		}
	}
	return staged, nil
}

func (s *Server) verifySwapCommit(ctx context.Context, jobID, token, stagedPath string) error {
	job, err := s.store.GetJob(ctx, jobID)
	if err != nil {
		return err
	}
	origInfo, err := s.prober.Probe(ctx, job.SrcPath)
	if err != nil {
		return fmt.Errorf("probe original: %w", err)
	}
	encInfo, err := s.prober.Probe(ctx, stagedPath)
	if err != nil {
		return fmt.Errorf("probe encoded: %w", err)
	}
	if err := probe.VerifyOutput(origInfo, encInfo, "av1"); err != nil {
		return fmt.Errorf("verify output: %w", err)
	}

	if err := s.store.TransitionFenced(ctx, jobID, token, store.StateSwapping); err != nil {
		return err
	}

	dstPath := job.DstPath
	if dstPath == "" {
		dstPath = deriveAV1Path(job.SrcPath)
	}

	if !s.cfg.Server.DryRun {
		if err := atomicMove(stagedPath, dstPath); err != nil {
			return fmt.Errorf("atomic swap: %w", err)
		}
		if s.cfg.Server.ReplaceOriginal && dstPath != job.SrcPath {
			_ = os.Remove(job.SrcPath)
		}
	} else {
		_ = os.Remove(stagedPath)
	}

	if err := s.store.Commit(ctx, jobID, token, dstPath, origInfo.SizeBytes, encInfo.SizeBytes); err != nil {
		return err
	}
	updatedJob, _ := s.store.GetJob(ctx, jobID)
	if updatedJob != nil {
		go s.runHooks(updatedJob, hooks.EventCompleted, "")
	}
	s.broadcast("job_done")
	return nil
}

func (s *Server) runHooks(job *store.Job, evType hooks.EventType, errMsg string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	sent, err := s.dispatcher.Dispatch(ctx, hooks.Event{
		Event:   evType,
		JobID:   job.ID,
		OldPath: job.SrcPath,
		NewPath: job.DstPath,
		OldSize: job.OrigSizeBytes,
		NewSize: job.NewSizeBytes,
		Error:   errMsg,
	})
	if err != nil {
		s.metrics.IncHookStatus(store.HookFailed)
		_ = s.store.UpdateHookStatus(ctx, job.ID, store.HookFailed, err.Error())
		return
	}
	if !sent {
		s.metrics.IncHookStatus(store.HookSkipped)
		_ = s.store.UpdateHookStatus(ctx, job.ID, store.HookSkipped, "")
		return
	}
	s.metrics.IncHookStatus(store.HookSent)
	_ = s.store.UpdateHookStatus(ctx, job.ID, store.HookSent, "")
}

func atomicMove(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	// Cross-device fallback: copy to sibling temp file, then rename atomically.
	tmp := dst + ".av1an.tmp"
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	out, err := os.Create(tmp)
	if err != nil {
		_ = in.Close()
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = in.Close()
		_ = out.Close()
		_ = os.Remove(tmp)
		return err
	}
	_ = in.Close()
	if err := out.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	_ = os.Remove(src)
	return nil
}

func deriveAV1Path(src string) string {
	ext := filepath.Ext(src)
	base := strings.TrimSuffix(src, ext)
	if strings.Contains(strings.ToLower(base), "av1") {
		return base + ".mkv"
	}
	return base + ".AV1.mkv"
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
