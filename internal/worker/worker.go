package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"av1an-cluster/internal/config"
	"av1an-cluster/internal/store"
	"av1an-cluster/internal/transport"
)

type ProgressFunc func(sceneCurrent, sceneTotal int)

type Encoder interface {
	Encode(ctx context.Context, inputPath, outputPath, tempDir string, onProgress ProgressFunc) error
}

// Av1anEncoder wraps the av1an CLI with crash-safe --temp and --resume.
type Av1anEncoder struct {
	Binary string
	Args   []string
}

var sceneRe = regexp.MustCompile(`(?i)scene\s+(\d+)\s*/\s*(\d+)|\[(\d+)/(\d+)\]`)

func (a *Av1anEncoder) Encode(ctx context.Context, inputPath, outputPath, tempDir string, onProgress ProgressFunc) error {
	bin := a.Binary
	if bin == "" {
		bin = "av1an"
	}
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return err
	}
	args := []string{"-i", inputPath, "-o", outputPath, "--temp", tempDir, "--resume", "-y"}
	args = append(args, a.Args...)

	cmd := exec.CommandContext(ctx, bin, args...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	var tail bytes.Buffer
	sc := bufio.NewScanner(stderr)
	for sc.Scan() {
		line := sc.Text()
		if tail.Len() > 4096 {
			tail.Reset()
		}
		tail.WriteString(line)
		tail.WriteByte('\n')
		if onProgress != nil {
			if cur, tot, ok := ParseSceneProgress(line); ok {
				onProgress(cur, tot)
			}
		}
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("av1an failed: %w: %s", err, strings.TrimSpace(tail.String()))
	}
	return nil
}

func ParseSceneProgress(line string) (int, int, bool) {
	m := sceneRe.FindStringSubmatch(line)
	if len(m) == 0 {
		return 0, 0, false
	}
	a, b := m[1], m[2]
	if a == "" {
		a, b = m[3], m[4]
	}
	cur, err1 := strconv.Atoi(a)
	tot, err2 := strconv.Atoi(b)
	if err1 != nil || err2 != nil || tot <= 0 {
		return 0, 0, false
	}
	return cur, tot, true
}

type Worker struct {
	cfg       config.WorkerConfig
	client    *http.Client
	transport transport.Transport
	encoder   Encoder
	now       func() time.Time
}

func New(cfg config.WorkerConfig, tr transport.Transport, enc Encoder, client *http.Client) *Worker {
	if client == nil {
		client = &http.Client{Timeout: 0}
	}
	if tr == nil {
		if cfg.Transport == "local-mount" {
			tr = &transport.LocalMountTransport{ServerURL: cfg.ServerURL, AuthToken: cfg.AuthToken, Client: client}
		} else {
			tr = &transport.HTTPTransport{ServerURL: cfg.ServerURL, AuthToken: cfg.AuthToken, Client: client}
		}
	}
	if enc == nil {
		enc = &Av1anEncoder{Args: cfg.Av1anArgs}
	}
	return &Worker{cfg: cfg, client: client, transport: tr, encoder: enc, now: time.Now}
}

func (w *Worker) SetClock(fn func() time.Time) {
	if fn != nil {
		w.now = fn
	}
}

func (w *Worker) Register(ctx context.Context) error {
	payload, _ := json.Marshal(store.Worker{
		NodeID:        w.cfg.NodeID,
		Transport:     w.transport.Name(),
		Encoder:       w.cfg.Encoder,
		MaxConcurrent: w.cfg.MaxConcurrent,
	})
	url := strings.TrimRight(w.cfg.ServerURL, "/") + "/v1/workers/register"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.AuthToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("register worker: status %d", resp.StatusCode)
	}
	return nil
}

// RunOnce attempts to lease and process one job. Returns (didWork, error).
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	nowFn := w.now
	if nowFn == nil {
		nowFn = time.Now
	}
	win, active := w.cfg.Schedule.ActiveWindow(nowFn())
	if !active {
		return false, nil
	}

	lease, err := w.claimLease(ctx)
	if err != nil || lease == nil {
		return false, err
	}

	jobDir := filepath.Join(w.cfg.ScratchDir, lease.JobID)
	srcLocal := filepath.Join(jobDir, "input"+filepath.Ext(lease.SrcPath))
	outLocal := filepath.Join(jobDir, "output.mkv")
	tempDir := filepath.Join(jobDir, "temp")
	defer func() { _ = os.RemoveAll(jobDir) }()

	var mu sync.Mutex
	sceneCur, sceneTot := 0, 0

	hbCtx, cancelHB := context.WithCancel(ctx)
	defer cancelHB()
	hbSecs := w.cfg.HeartbeatSeconds
	if hbSecs <= 0 {
		hbSecs = 30
	}
	go func() {
		ticker := time.NewTicker(time.Duration(hbSecs) * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				mu.Lock()
				c, t := sceneCur, sceneTot
				mu.Unlock()
				_ = w.sendHeartbeat(hbCtx, lease.JobID, lease.LeaseToken, c, t)
			}
		}
	}()

	if err := w.transport.FetchSource(ctx, lease.JobID, lease.SrcPath, srcLocal); err != nil {
		_ = w.reportFail(ctx, lease.JobID, lease.LeaseToken, err.Error())
		return true, err
	}

	enc := w.encoder
	if len(win.ThrottleArgs) > 0 {
		if avEnc, ok := enc.(*Av1anEncoder); ok {
			cp := *avEnc
			cp.Args = win.ThrottleArgs
			enc = &cp
		}
	}

	if err := enc.Encode(ctx, srcLocal, outLocal, tempDir, func(c, t int) {
		mu.Lock()
		sceneCur, sceneTot = c, t
		mu.Unlock()
	}); err != nil {
		_ = w.reportFail(ctx, lease.JobID, lease.LeaseToken, err.Error())
		return true, err
	}

	if err := w.transport.UploadOutput(ctx, lease.JobID, lease.LeaseToken, outLocal); err != nil {
		_ = w.reportFail(ctx, lease.JobID, lease.LeaseToken, err.Error())
		return true, err
	}
	return true, nil
}

func (w *Worker) Run(ctx context.Context) error {
	_ = w.Register(ctx)
	pollSecs := w.cfg.PollSeconds
	if pollSecs <= 0 {
		pollSecs = 5
	}
	ticker := time.NewTicker(time.Duration(pollSecs) * time.Second)
	defer ticker.Stop()
	for {
		worked, _ := w.RunOnce(ctx)
		if worked {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			_ = w.Register(ctx)
		}
	}
}

func (w *Worker) claimLease(ctx context.Context) (*store.Lease, error) {
	body, _ := json.Marshal(map[string]string{"node_id": w.cfg.NodeID})
	url := strings.TrimRight(w.cfg.ServerURL, "/") + "/v1/leases"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.AuthToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return nil, fmt.Errorf("claim lease: status %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	var lease store.Lease
	if err := json.NewDecoder(resp.Body).Decode(&lease); err != nil {
		return nil, err
	}
	return &lease, nil
}

func (w *Worker) sendHeartbeat(ctx context.Context, jobID, token string, cur, tot int) error {
	body, _ := json.Marshal(map[string]any{
		"lease_token":   token,
		"scene_current": cur,
		"scene_total":   tot,
	})
	url := strings.TrimRight(w.cfg.ServerURL, "/") + "/v1/leases/" + jobID + "/heartbeat"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lease-Token", token)
	if w.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.AuthToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}

func (w *Worker) reportFail(ctx context.Context, jobID, token, errMsg string) error {
	body, _ := json.Marshal(map[string]string{
		"lease_token": token,
		"error":       errMsg,
	})
	url := strings.TrimRight(w.cfg.ServerURL, "/") + "/v1/leases/" + jobID + "/fail"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lease-Token", token)
	if w.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.AuthToken)
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return nil
}
