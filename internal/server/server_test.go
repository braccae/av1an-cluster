package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"av1an-cluster/internal/config"
	"av1an-cluster/internal/hooks"
	"av1an-cluster/internal/probe"
	"av1an-cluster/internal/store"
)

type fakeProber struct {
	infoByPath map[string]probe.MediaInfo
	defaultEnc probe.MediaInfo
}

func (f *fakeProber) Probe(_ context.Context, path string) (probe.MediaInfo, error) {
	if info, ok := f.infoByPath[path]; ok {
		return info, nil
	}
	st, err := os.Stat(path)
	if err != nil {
		return probe.MediaInfo{}, err
	}
	info := f.defaultEnc
	if info.SizeBytes == 0 {
		info.SizeBytes = st.Size()
	}
	return info, nil
}

func newTestServer(t *testing.T, cfg config.Config, prober probe.Prober) (*Server, *store.SQLiteStore, *httptest.Server) {
	t.Helper()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "cluster.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	srv := New(cfg, st, prober, hooks.NewDispatcher(cfg.Hooks, nil))
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, st, ts
}

func TestAuthAndHealthz(t *testing.T) {
	cfg := config.Default()
	cfg.Server.AuthToken = "secret-token"
	cfg.Server.StagingDir = t.TempDir()
	_, _, ts := newTestServer(t, cfg, &fakeProber{})

	resp, err := http.Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Unauthenticated worker lease request must be 401.
	resp, err = http.Post(ts.URL+"/v1/leases", "application/json", strings.NewReader(`{"node_id":"w1"}`))
	if err != nil {
		t.Fatalf("POST /v1/leases: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}

	// Authenticated worker lease request with empty queue must be 204.
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/leases", strings.NewReader(`{"node_id":"w1"}`))
	req.Header.Set("Authorization", "Bearer secret-token")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("authed POST /v1/leases: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", resp.StatusCode)
	}
}

func TestScanSkipsAV1AndEnqueuesH264(t *testing.T) {
	mediaDir := t.TempDir()
	h264Path := filepath.Join(mediaDir, "movie.mkv")
	av1Path := filepath.Join(mediaDir, "already.AV1.mkv")
	txtPath := filepath.Join(mediaDir, "readme.txt")
	_ = os.WriteFile(h264Path, []byte("original-h264-bytes"), 0o644)
	_ = os.WriteFile(av1Path, []byte("already-av1-bytes"), 0o644)
	_ = os.WriteFile(txtPath, []byte("ignore"), 0o644)

	cfg := config.Default()
	cfg.Server.MediaRoots = []string{mediaDir}
	cfg.Server.StagingDir = t.TempDir()

	prober := &fakeProber{
		infoByPath: map[string]probe.MediaInfo{
			h264Path: {VideoCodec: "h264", DurationSecs: 100, SizeBytes: 19},
			av1Path:  {VideoCodec: "av1", DurationSecs: 100, SizeBytes: 17},
		},
	}
	_, st, ts := newTestServer(t, cfg, prober)

	resp, err := http.Post(ts.URL+"/api/scan", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /api/scan: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var res map[string]int
	_ = json.NewDecoder(resp.Body).Decode(&res)
	if res["added"] != 1 || res["skipped"] != 1 {
		t.Fatalf("unexpected scan result: %+v", res)
	}

	jobs, total, err := st.ListJobs(context.Background(), store.ListFilter{Limit: 10})
	if err != nil || total != 1 || jobs[0].SrcPath != h264Path {
		t.Fatalf("unexpected jobs after scan: total=%d jobs=%+v err=%v", total, jobs, err)
	}
}

func TestFullHTTPUploadVerifySwapAndHooks(t *testing.T) {
	mediaDir := t.TempDir()
	srcPath := filepath.Join(mediaDir, "clip.mkv")
	dstPath := filepath.Join(mediaDir, "clip.AV1.mkv")
	srcData := bytes.Repeat([]byte("A"), 2048)
	encData := bytes.Repeat([]byte("B"), 1024)
	if err := os.WriteFile(srcPath, srcData, 0o644); err != nil {
		t.Fatalf("write src: %v", err)
	}

	cfg := config.Default()
	cfg.Server.StagingDir = t.TempDir()
	cfg.Server.ReplaceOriginal = true

	prober := &fakeProber{
		infoByPath: map[string]probe.MediaInfo{
			srcPath: {VideoCodec: "h264", DurationSecs: 120, SizeBytes: int64(len(srcData))},
		},
		defaultEnc: probe.MediaInfo{VideoCodec: "av1", AudioCodec: "opus", DurationSecs: 119.5},
	}
	_, st, ts := newTestServer(t, cfg, prober)

	// Enqueue via API.
	enqBody, _ := json.Marshal(map[string]string{"src_path": srcPath, "dst_path": dstPath})
	resp, err := http.Post(ts.URL+"/api/jobs", "application/json", bytes.NewReader(enqBody))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("enqueue failed: resp=%v err=%v", resp, err)
	}
	var job store.Job
	_ = json.NewDecoder(resp.Body).Decode(&job)
	_ = resp.Body.Close()

	// Claim lease.
	resp, err = http.Post(ts.URL+"/v1/leases", "application/json", strings.NewReader(`{"node_id":"worker-1"}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("lease failed: resp=%v err=%v", resp, err)
	}
	var lease store.Lease
	_ = json.NewDecoder(resp.Body).Decode(&lease)
	_ = resp.Body.Close()

	// Fetch partial range from /source.
	rangeReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/v1/jobs/"+job.ID+"/source", nil)
	rangeReq.Header.Set("Range", "bytes=1024-")
	resp, err = http.DefaultClient.Do(rangeReq)
	if err != nil || resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range fetch failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Upload with bad SHA256 must fail 400.
	badPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/jobs/"+job.ID+"/output", bytes.NewReader(encData))
	badPut.Header.Set("X-Lease-Token", lease.LeaseToken)
	badPut.Header.Set("X-Content-SHA256", "deadbeef")
	resp, err = http.DefaultClient.Do(badPut)
	if err != nil {
		t.Fatalf("bad sha put: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 on sha mismatch, got %d", resp.StatusCode)
	}

	// Upload with valid SHA256 succeeds and atomically swaps + removes original.
	sum := sha256.Sum256(encData)
	goodPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/jobs/"+job.ID+"/output", bytes.NewReader(encData))
	goodPut.Header.Set("X-Lease-Token", lease.LeaseToken)
	goodPut.Header.Set("X-Content-SHA256", hex.EncodeToString(sum[:]))
	resp, err = http.DefaultClient.Do(goodPut)
	if err != nil {
		t.Fatalf("good sha put: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on valid upload, got %d", resp.StatusCode)
	}

	gotBytes, err := os.ReadFile(dstPath)
	if err != nil || !bytes.Equal(gotBytes, encData) {
		t.Fatalf("swapped destination mismatch: err=%v len=%d", err, len(gotBytes))
	}
	if _, err := os.Stat(srcPath); !os.IsNotExist(err) {
		t.Fatalf("expected original source removed when replace_original=true")
	}

	// Wait briefly for async hook goroutine to mark HookSkipped (default-off hooks).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		updated, err := st.GetJob(context.Background(), job.ID)
		if err == nil && updated.HookStatus == store.HookSkipped {
			if updated.State != store.StateDone {
				t.Fatalf("expected done state, got %s", updated.State)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for hook_status=skipped")
}

func TestPrometheusMetricsEndpoint(t *testing.T) {
	cfg := config.Default()
	cfg.Server.StagingDir = t.TempDir()
	cfg.Server.MetricsEnabled = true
	_, st, ts := newTestServer(t, cfg, &fakeProber{})

	_, _ = st.Enqueue(context.Background(), "/media/m1.mkv", "/media/m1.AV1.mkv", 4096)

	resp, err := http.Get(ts.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	text := string(body)
	if !strings.Contains(text, `av1an_cluster_jobs_total{state="queued"} 1`) {
		t.Fatalf("expected queued job gauge in /metrics:\n%s", text)
	}
}
