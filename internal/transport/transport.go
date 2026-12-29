package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// Transport abstracts how workers obtain input media and return encoded output.
type Transport interface {
	Name() string
	FetchSource(ctx context.Context, jobID, srcPath, dstLocal string) error
	UploadOutput(ctx context.Context, jobID, leaseToken, localOutput string) error
}

// HTTPTransport streams source files with Range resume and uploads finished outputs via HTTP PUT.
type HTTPTransport struct {
	ServerURL string
	AuthToken string
	Client    *http.Client
}

func (h *HTTPTransport) Name() string { return "http" }

func (h *HTTPTransport) client() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	return http.DefaultClient
}

func (h *HTTPTransport) FetchSource(ctx context.Context, jobID, _ string, dstLocal string) error {
	if err := os.MkdirAll(filepath.Dir(dstLocal), 0o755); err != nil {
		return err
	}
	var offset int64
	if st, err := os.Stat(dstLocal); err == nil {
		offset = st.Size()
	}

	url := strings.TrimRight(h.ServerURL, "/") + "/v1/jobs/" + jobID + "/source"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if h.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+h.AuthToken)
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}

	resp, err := h.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	var f *os.File
	switch resp.StatusCode {
	case http.StatusPartialContent:
		f, err = os.OpenFile(dstLocal, os.O_WRONLY|os.O_APPEND, 0o644)
	case http.StatusOK:
		f, err = os.Create(dstLocal)
	case http.StatusRequestedRangeNotSatisfiable:
		return nil
	default:
		return fmt.Errorf("fetch source %s: status %d", jobID, resp.StatusCode)
	}
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = io.Copy(f, resp.Body)
	return err
}

func (h *HTTPTransport) UploadOutput(ctx context.Context, jobID, leaseToken, localOutput string) error {
	sum, size, err := fileSHA256(localOutput)
	if err != nil {
		return err
	}
	f, err := os.Open(localOutput)
	if err != nil {
		return err
	}
	defer f.Close()

	url := strings.TrimRight(h.ServerURL, "/") + "/v1/jobs/" + jobID + "/output"
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, f)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Lease-Token", leaseToken)
	req.Header.Set("X-Content-SHA256", sum)
	if h.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+h.AuthToken)
	}

	resp, err := h.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("upload output %s: status %d: %s", jobID, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// LocalMountTransport reads from a shared mount and notifies the server of a staged path for zero-hop swap.
type LocalMountTransport struct {
	ServerURL string
	AuthToken string
	Client    *http.Client
}

func (l *LocalMountTransport) Name() string { return "local-mount" }

func (l *LocalMountTransport) client() *http.Client {
	if l.Client != nil {
		return l.Client
	}
	return http.DefaultClient
}

func (l *LocalMountTransport) FetchSource(_ context.Context, _, srcPath, dstLocal string) error {
	if _, err := os.Stat(srcPath); err != nil {
		return fmt.Errorf("shared mount source missing: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(dstLocal), 0o755); err != nil {
		return err
	}
	_ = os.Remove(dstLocal)
	return os.Symlink(srcPath, dstLocal)
}

func (l *LocalMountTransport) UploadOutput(ctx context.Context, jobID, leaseToken, localOutput string) error {
	url := strings.TrimRight(l.ServerURL, "/") + "/v1/jobs/" + jobID + "/commit-local"
	payload := fmt.Sprintf(`{"staged_path":%q}`, localOutput)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, strings.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Lease-Token", leaseToken)
	if l.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+l.AuthToken)
	}
	resp, err := l.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("commit local %s: status %d: %s", jobID, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}
