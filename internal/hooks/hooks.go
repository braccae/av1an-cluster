package hooks

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"av1an-cluster/internal/config"
)

type EventType string

const (
	EventCompleted EventType = "completed"
	EventFailed    EventType = "failed"
)

type Event struct {
	Event     EventType `json:"event"`
	JobID     string    `json:"job_id"`
	OldPath   string    `json:"old_path"`
	NewPath   string    `json:"new_path"`
	OldSize   int64     `json:"old_size"`
	NewSize   int64     `json:"new_size"`
	Error     string    `json:"error,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

type Dispatcher struct {
	cfg     config.HooksConfig
	client  *http.Client
	backoff time.Duration
}

func NewDispatcher(cfg config.HooksConfig, client *http.Client) *Dispatcher {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &Dispatcher{
		cfg:     cfg,
		client:  client,
		backoff: 200 * time.Millisecond,
	}
}

// Dispatch runs configured built-in notifiers and/or the optional default-off webhook sink.
// Returns (sentAny, error). Hook failures are intentionally decoupled from file swaps.
func (d *Dispatcher) Dispatch(ctx context.Context, ev Event) (bool, error) {
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	mode := d.cfg.NotifyMode
	if mode == "" {
		mode = config.NotifyBuiltin
	}

	var errs []string
	sentAny := false

	if mode == config.NotifyBuiltin || mode == config.NotifyBoth {
		if ev.Event == EventCompleted {
			ok, err := d.dispatchBuiltins(ctx, ev)
			if ok {
				sentAny = true
			}
			if err != nil {
				errs = append(errs, err.Error())
			}
		}
	}

	if (mode == config.NotifyWebhook || mode == config.NotifyBoth) && d.cfg.Webhook.Enabled && d.cfg.Webhook.URL != "" {
		sentAny = true
		if err := d.dispatchWebhook(ctx, ev); err != nil {
			errs = append(errs, fmt.Sprintf("webhook: %v", err))
		}
	}

	if len(errs) > 0 {
		return sentAny, errors.New(strings.Join(errs, "; "))
	}
	return sentAny, nil
}

func (d *Dispatcher) dispatchBuiltins(ctx context.Context, ev Event) (bool, error) {
	var errs []string
	sent := false

	checkArr := func(name string, svc config.ArrServiceConfig, endpoint, cmdName string) {
		if !svc.Enabled || svc.URL == "" {
			return
		}
		if svc.PathPrefix != "" && !strings.HasPrefix(ev.NewPath, svc.PathPrefix) && !strings.HasPrefix(ev.OldPath, svc.PathPrefix) {
			return
		}
		sent = true
		url := strings.TrimRight(svc.URL, "/") + endpoint
		body, _ := json.Marshal(map[string]any{"name": cmdName})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if svc.APIKey != "" {
			req.Header.Set("X-Api-Key", svc.APIKey)
		}
		resp, err := d.client.Do(req)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", name, err))
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 300 {
			errs = append(errs, fmt.Sprintf("%s: status %d", name, resp.StatusCode))
		}
	}

	checkArr("sonarr", d.cfg.Sonarr, "/api/v3/command", "RescanSeries")
	checkArr("radarr", d.cfg.Radarr, "/api/v3/command", "RescanMovie")
	checkArr("lidarr", d.cfg.Lidarr, "/api/v1/command", "RescanArtist")

	if d.cfg.Jellyfin.Enabled && d.cfg.Jellyfin.URL != "" {
		sent = true
		var updates []map[string]string
		if ev.OldPath != "" && ev.NewPath != "" && ev.OldPath != ev.NewPath {
			updates = []map[string]string{
				{"Path": ev.OldPath, "UpdateType": "Deleted"},
				{"Path": ev.NewPath, "UpdateType": "Created"},
			}
		} else {
			path := ev.NewPath
			if path == "" {
				path = ev.OldPath
			}
			updates = []map[string]string{
				{"Path": path, "UpdateType": "Modified"},
			}
		}
		body, _ := json.Marshal(map[string]any{"Updates": updates})
		url := strings.TrimRight(d.cfg.Jellyfin.URL, "/") + "/Library/Media/Updated"
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			errs = append(errs, fmt.Sprintf("jellyfin: %v", err))
		} else {
			req.Header.Set("Content-Type", "application/json")
			if d.cfg.Jellyfin.APIKey != "" {
				req.Header.Set("X-Emby-Token", d.cfg.Jellyfin.APIKey)
			}
			resp, err := d.client.Do(req)
			if err != nil {
				errs = append(errs, fmt.Sprintf("jellyfin: %v", err))
			} else {
				_ = resp.Body.Close()
				if resp.StatusCode >= 300 {
					errs = append(errs, fmt.Sprintf("jellyfin: status %d", resp.StatusCode))
				}
			}
		}
	}

	if len(errs) > 0 {
		return sent, errors.New(strings.Join(errs, "; "))
	}
	return sent, nil
}

func (d *Dispatcher) dispatchWebhook(ctx context.Context, ev Event) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	retries := d.cfg.Webhook.MaxRetries
	if retries <= 0 {
		retries = 1
	}

	var lastErr error
	for attempt := 0; attempt < retries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(d.backoff * time.Duration(attempt)):
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.cfg.Webhook.URL, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		if d.cfg.Webhook.Secret != "" {
			mac := hmac.New(sha256.New, []byte(d.cfg.Webhook.Secret))
			_, _ = mac.Write(payload)
			req.Header.Set("X-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		}
		resp, err := d.client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return nil
		}
		lastErr = fmt.Errorf("status %d", resp.StatusCode)
		if resp.StatusCode < 500 {
			return lastErr
		}
	}
	return lastErr
}
