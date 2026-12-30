package worker

import (
	"bytes"
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"av1an-cluster/internal/config"
	"av1an-cluster/internal/hooks"
	"av1an-cluster/internal/probe"
	"av1an-cluster/internal/schedule"
	"av1an-cluster/internal/server"
	"av1an-cluster/internal/store"
)

type stubProber struct {
	srcPath string
}

func (p *stubProber) Probe(_ context.Context, path string) (probe.MediaInfo, error) {
	st, err := os.Stat(path)
	if err != nil {
		return probe.MediaInfo{}, err
	}
	if path == p.srcPath {
		return probe.MediaInfo{VideoCodec: "h264", DurationSecs: 60, SizeBytes: st.Size()}, nil
	}
	return probe.MediaInfo{VideoCodec: "av1", AudioCodec: "opus", DurationSecs: 60, SizeBytes: st.Size()}, nil
}

type stubEncoder struct {
	payload []byte
	err     error
}

func (e *stubEncoder) Encode(_ context.Context, inputPath, outputPath, _ string, onProgress ProgressFunc) error {
	if _, err := os.Stat(inputPath); err != nil {
		return err
	}
	if onProgress != nil {
		onProgress(3, 10)
		onProgress(10, 10)
	}
	if e.err != nil {
		return e.err
	}
	return os.WriteFile(outputPath, e.payload, 0o644)
}

func TestParseSceneProgress(t *testing.T) {
	tests := []struct {
		line    string
		wantCur int
		wantTot int
		wantOK  bool
	}{
		{"Encoding scene 4/20", 4, 20, true},
		{"[12/50] 24% 1.2 fps", 12, 50, true},
		{"random log line", 0, 0, false},
		{"scene 0/0", 0, 0, false},
	}
	for _, tc := range tests {
		cur, tot, ok := ParseSceneProgress(tc.line)
		if ok != tc.wantOK || cur != tc.wantCur || tot != tc.wantTot {
			t.Fatalf("ParseSceneProgress(%q) = (%d,%d,%v), want (%d,%d,%v)",
				tc.line, cur, tot, ok, tc.wantCur, tc.wantTot, tc.wantOK)
		}
	}
}

func TestWorkerE2EHTTPAndLocalMount(t *testing.T) {
	for _, transportMode := range []string{"http", "local-mount"} {
		t.Run(transportMode, func(t *testing.T) {
			mediaDir := t.TempDir()
			srcPath := filepath.Join(mediaDir, "episode.mkv")
			dstPath := filepath.Join(mediaDir, "episode.AV1.mkv")
			srcContent := bytes.Repeat([]byte("S"), 4096)
			encContent := bytes.Repeat([]byte("E"), 1024)
			if err := os.WriteFile(srcPath, srcContent, 0o644); err != nil {
				t.Fatalf("write src: %v", err)
			}

			cfg := config.Default()
			cfg.Server.AuthToken = "cluster-tok"
			cfg.Server.StagingDir = t.TempDir()

			st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "e2e.db"))
			if err != nil {
				t.Fatalf("OpenSQLite: %v", err)
			}
			defer func() { _ = st.Close() }()

			srv := server.New(cfg, st, &stubProber{srcPath: srcPath}, hooks.NewDispatcher(cfg.Hooks, nil))
			ts := httptest.NewServer(srv.Handler())
			defer ts.Close()

			job, err := st.Enqueue(context.Background(), srcPath, dstPath, int64(len(srcContent)))
			if err != nil {
				t.Fatalf("Enqueue: %v", err)
			}

			wCfg := cfg.Worker
			wCfg.ServerURL = ts.URL
			wCfg.NodeID = "node-" + transportMode
			wCfg.AuthToken = "cluster-tok"
			wCfg.Transport = transportMode
			wCfg.ScratchDir = t.TempDir()
			wCfg.HeartbeatSeconds = 1

			w := New(wCfg, nil, &stubEncoder{payload: encContent}, ts.Client())
			if err := w.Register(context.Background()); err != nil {
				t.Fatalf("Register: %v", err)
			}

			worked, err := w.RunOnce(context.Background())
			if err != nil || !worked {
				t.Fatalf("RunOnce: worked=%v err=%v", worked, err)
			}

			// Second RunOnce finds empty queue.
			worked2, err := w.RunOnce(context.Background())
			if err != nil || worked2 {
				t.Fatalf("RunOnce empty: worked=%v err=%v", worked2, err)
			}

			gotBytes, err := os.ReadFile(dstPath)
			if err != nil || !bytes.Equal(gotBytes, encContent) {
				t.Fatalf("dst content mismatch: err=%v len=%d", err, len(gotBytes))
			}

			// Wait for async hook status update so DB close is clean.
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				updated, err := st.GetJob(context.Background(), job.ID)
				if err == nil && updated.State == store.StateDone && updated.HookStatus == store.HookSkipped {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Fatalf("job did not settle to done + hook_status=skipped")
		})
	}
}

func TestWorkerScheduleBlocksOutsideWindowAndRunsInside(t *testing.T) {
	mediaDir := t.TempDir()
	srcPath := filepath.Join(mediaDir, "movie.mkv")
	dstPath := filepath.Join(mediaDir, "movie.AV1.mkv")
	_ = os.WriteFile(srcPath, bytes.Repeat([]byte("X"), 2048), 0o644)

	cfg := config.Default()
	cfg.Server.StagingDir = t.TempDir()
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "sched.db"))
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	defer func() { _ = st.Close() }()

	srv := server.New(cfg, st, &stubProber{srcPath: srcPath}, hooks.NewDispatcher(cfg.Hooks, nil))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	job, err := st.Enqueue(context.Background(), srcPath, dstPath, 2048)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	wCfg := cfg.Worker
	wCfg.ServerURL = ts.URL
	wCfg.NodeID = "sched-worker"
	wCfg.ScratchDir = t.TempDir()
	wCfg.Schedule = schedule.Schedule{
		Enabled:  true,
		Timezone: "UTC",
		Windows:  []schedule.Window{{Start: "22:00", End: "06:00"}},
	}

	w := New(wCfg, nil, &stubEncoder{payload: bytes.Repeat([]byte("Y"), 1024)}, ts.Client())

	// 14:00 UTC is outside 22:00-06:00 -> worker must not lease the job.
	w.SetClock(func() time.Time { return time.Date(2026, 12, 29, 14, 0, 0, 0, time.UTC) })
	worked, err := w.RunOnce(context.Background())
	if err != nil || worked {
		t.Fatalf("expected paused outside window, got worked=%v err=%v", worked, err)
	}
	stillQueued, _ := st.GetJob(context.Background(), job.ID)
	if stillQueued.State != store.StateQueued {
		t.Fatalf("expected job still queued, got %s", stillQueued.State)
	}

	// 23:00 UTC is inside 22:00-06:00 -> worker leases and completes the job.
	w.SetClock(func() time.Time { return time.Date(2026, 12, 29, 23, 0, 0, 0, time.UTC) })
	worked, err = w.RunOnce(context.Background())
	if err != nil || !worked {
		t.Fatalf("expected active inside window, got worked=%v err=%v", worked, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		done, _ := st.GetJob(context.Background(), job.ID)
		if done != nil && done.State == store.StateDone && done.HookStatus == store.HookSkipped {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("scheduled job did not settle to done")
}
