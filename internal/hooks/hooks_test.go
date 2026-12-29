package hooks

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"av1an-cluster/internal/config"
)

func TestDispatchBuiltinsAndPathPrefix(t *testing.T) {
	var sonarrHits, radarrHits, jellyfinHits atomic.Int32
	var jellyfinPayload map[string][]map[string]string

	mux := http.NewServeMux()
	mux.HandleFunc("/sonarr/api/v3/command", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Api-Key") != "sonarr-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		sonarrHits.Add(1)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("/radarr/api/v3/command", func(w http.ResponseWriter, r *http.Request) {
		radarrHits.Add(1)
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("/jellyfin/Library/Media/Updated", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Emby-Token") != "jf-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&jellyfinPayload)
		jellyfinHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})

	ts := httptest.NewServer(mux)
	defer ts.Close()

	cfg := config.HooksConfig{
		NotifyMode: config.NotifyBuiltin,
		Sonarr: config.ArrServiceConfig{
			Enabled:    true,
			URL:        ts.URL + "/sonarr",
			APIKey:     "sonarr-key",
			PathPrefix: "/media/tv",
		},
		Radarr: config.ArrServiceConfig{
			Enabled:    true,
			URL:        ts.URL + "/radarr",
			APIKey:     "radarr-key",
			PathPrefix: "/media/movies",
		},
		Jellyfin: config.JellyfinConfig{
			Enabled: true,
			URL:     ts.URL + "/jellyfin",
			APIKey:  "jf-key",
		},
		Webhook: config.WebhookConfig{
			Enabled: false,
			URL:     ts.URL + "/webhook-should-not-run",
		},
	}

	disp := NewDispatcher(cfg, ts.Client())
	sent, err := disp.Dispatch(context.Background(), Event{
		Event:   EventCompleted,
		JobID:   "job-1",
		OldPath: "/media/tv/Show/S01E01.mkv",
		NewPath: "/media/tv/Show/S01E01.AV1.mkv",
	})
	if err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	if !sent {
		t.Fatalf("expected sent=true")
	}
	if sonarrHits.Load() != 1 || radarrHits.Load() != 0 || jellyfinHits.Load() != 1 {
		t.Fatalf("unexpected hit counts: sonarr=%d radarr=%d jellyfin=%d", sonarrHits.Load(), radarrHits.Load(), jellyfinHits.Load())
	}
	if len(jellyfinPayload["Updates"]) != 2 {
		t.Fatalf("expected 2 jellyfin updates (Deleted+Created), got %+v", jellyfinPayload)
	}
}

func TestDispatchWebhookHMACAndRetry(t *testing.T) {
	var attempts atomic.Int32
	var gotSig string
	var gotBody []byte

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		gotSig = r.Header.Get("X-Signature-256")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	secret := "top-secret-hmac"
	cfg := config.HooksConfig{
		NotifyMode: config.NotifyWebhook,
		Webhook: config.WebhookConfig{
			Enabled:    true,
			URL:        ts.URL,
			Secret:     secret,
			MaxRetries: 3,
		},
	}

	disp := NewDispatcher(cfg, ts.Client())
	disp.backoff = 10 * time.Millisecond

	sent, err := disp.Dispatch(context.Background(), Event{
		Event:   EventFailed,
		JobID:   "job-2",
		OldPath: "/media/movies/A.mkv",
		Error:   "encoder crashed",
	})
	if err != nil {
		t.Fatalf("Dispatch webhook: %v", err)
	}
	if !sent || attempts.Load() != 2 {
		t.Fatalf("expected sent=true attempts=2, got sent=%v attempts=%d", sent, attempts.Load())
	}

	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(gotBody)
	wantSig := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	if gotSig != wantSig {
		t.Fatalf("HMAC mismatch: got %q want %q", gotSig, wantSig)
	}
}

func TestWebhookDefaultOffSkips(t *testing.T) {
	cfg := config.Default().Hooks
	disp := NewDispatcher(cfg, nil)
	sent, err := disp.Dispatch(context.Background(), Event{
		Event:   EventCompleted,
		JobID:   "job-3",
		OldPath: "/media/movies/B.mkv",
		NewPath: "/media/movies/B.AV1.mkv",
	})
	if err != nil || sent {
		t.Fatalf("expected default hooks skipped (sent=false, err=nil), got sent=%v err=%v", sent, err)
	}
}
