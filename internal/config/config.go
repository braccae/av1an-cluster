package config

import (
	"encoding/json"
	"os"
	"strconv"
	"strings"
	"time"

	"av1an-cluster/internal/schedule"
)

type NotifyMode string

const (
	NotifyBuiltin NotifyMode = "builtin"
	NotifyWebhook NotifyMode = "webhook"
	NotifyBoth    NotifyMode = "both"
)

type ArrServiceConfig struct {
	Enabled    bool   `json:"enabled"`
	URL        string `json:"url"`
	APIKey     string `json:"api_key"`
	PathPrefix string `json:"path_prefix"`
}

type JellyfinConfig struct {
	Enabled bool   `json:"enabled"`
	URL     string `json:"url"`
	APIKey  string `json:"api_key"`
}

type WebhookConfig struct {
	Enabled    bool   `json:"enabled"`
	URL        string `json:"url"`
	Secret     string `json:"secret"`
	MaxRetries int    `json:"max_retries"`
}

type HooksConfig struct {
	NotifyMode NotifyMode       `json:"notify_mode"`
	Sonarr     ArrServiceConfig `json:"sonarr"`
	Radarr     ArrServiceConfig `json:"radarr"`
	Lidarr     ArrServiceConfig `json:"lidarr"`
	Jellyfin   JellyfinConfig   `json:"jellyfin"`
	Webhook    WebhookConfig    `json:"webhook"`
}

type ServerConfig struct {
	ListenAddr           string   `json:"listen_addr"`
	DBDriver             string   `json:"db_driver"`
	DBPath               string   `json:"db_path"`
	PostgresDSN          string   `json:"postgres_dsn"`
	AuthToken            string   `json:"auth_token"`
	MediaRoots           []string `json:"media_roots"`
	StagingDir           string   `json:"staging_dir"`
	LeaseTTLSeconds      int      `json:"lease_ttl_seconds"`
	MaxConcurrentUploads int      `json:"max_concurrent_uploads"`
	EventBusURL          string   `json:"event_bus_url"`
	EventBusChannel      string   `json:"event_bus_channel"`
	MetricsEnabled       bool     `json:"metrics_enabled"`
	DryRun               bool     `json:"dry_run"`
	ReplaceOriginal      bool     `json:"replace_original"`
}

type WorkerConfig struct {
	ServerURL        string   `json:"server_url"`
	NodeID           string   `json:"node_id"`
	AuthToken        string   `json:"auth_token"`
	Transport        string   `json:"transport"` // "http" or "local-mount"
	ScratchDir       string   `json:"scratch_dir"`
	Encoder          string   `json:"encoder"` // "svt-av1"
	Av1anArgs        []string `json:"av1an_args"`
	PollSeconds      int      `json:"poll_seconds"`
	HeartbeatSeconds int               `json:"heartbeat_seconds"`
	MaxConcurrent    int               `json:"max_concurrent"`
	Schedule         schedule.Schedule `json:"schedule"`
}

type Config struct {
	Server ServerConfig `json:"server"`
	Worker WorkerConfig `json:"worker"`
	Hooks  HooksConfig  `json:"hooks"`
}

func Default() Config {
	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-1"
	}
	return Config{
		Server: ServerConfig{
			ListenAddr:           ":8080",
			DBDriver:             "sqlite",
			DBPath:               "./av1an-cluster.db",
			MediaRoots:           []string{"/media"},
			StagingDir:           "./staging",
			LeaseTTLSeconds:      120,
			MaxConcurrentUploads: 2,
			EventBusChannel:      "av1an-cluster:events",
			MetricsEnabled:       true,
			DryRun:               false,
			ReplaceOriginal:      false,
		},
		Worker: WorkerConfig{
			ServerURL:        "http" + "://127.0.0.1:8080",
			NodeID:           hostname,
			Transport:        "http",
			ScratchDir:       "./scratch",
			Encoder:          "svt-av1",
			Av1anArgs:        []string{"-e", "svt-av1", "-v", "--preset 5 --crf 28 --input-depth 10", "-a", "-c:a libopus -b:a 128k"},
			PollSeconds:      5,
			HeartbeatSeconds: 30,
			MaxConcurrent:    1,
		},
		Hooks: HooksConfig{
			NotifyMode: NotifyBuiltin,
			Webhook: WebhookConfig{
				Enabled:    false,
				MaxRetries: 3,
			},
		},
	}
}

func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return cfg, err
		}
		if err := json.Unmarshal(data, &cfg); err != nil {
			return cfg, err
		}
	}
	applyEnv(&cfg)
	if cfg.Server.DBDriver == "" {
		cfg.Server.DBDriver = "sqlite"
	}
	if cfg.Server.LeaseTTLSeconds <= 0 {
		cfg.Server.LeaseTTLSeconds = 120
	}
	if cfg.Server.MaxConcurrentUploads <= 0 {
		cfg.Server.MaxConcurrentUploads = 2
	}
	if cfg.Worker.HeartbeatSeconds <= 0 {
		cfg.Worker.HeartbeatSeconds = 30
	}
	if cfg.Worker.PollSeconds <= 0 {
		cfg.Worker.PollSeconds = 5
	}
	if cfg.Worker.Transport == "" {
		cfg.Worker.Transport = "http"
	}
	if cfg.Hooks.NotifyMode == "" {
		cfg.Hooks.NotifyMode = NotifyBuiltin
	}
	return cfg, nil
}

func applyEnv(cfg *Config) {
	if v := os.Getenv("AV1AN_LISTEN_ADDR"); v != "" {
		cfg.Server.ListenAddr = v
	}
	if v := os.Getenv("AV1AN_DB_DRIVER"); v != "" {
		cfg.Server.DBDriver = strings.ToLower(v)
	}
	if v := os.Getenv("AV1AN_DB_PATH"); v != "" {
		cfg.Server.DBPath = v
	}
	if v := os.Getenv("AV1AN_POSTGRES_DSN"); v != "" {
		cfg.Server.PostgresDSN = v
	}
	if v := os.Getenv("AV1AN_AUTH_TOKEN"); v != "" {
		cfg.Server.AuthToken = v
		cfg.Worker.AuthToken = v
	}
	if v := os.Getenv("AV1AN_STAGING_DIR"); v != "" {
		cfg.Server.StagingDir = v
	}
	if v := os.Getenv("AV1AN_EVENT_BUS_URL"); v != "" {
		cfg.Server.EventBusURL = v
	}
	if v := os.Getenv("AV1AN_EVENT_BUS_CHANNEL"); v != "" {
		cfg.Server.EventBusChannel = v
	}
	if v := os.Getenv("AV1AN_MEDIA_ROOTS"); v != "" {
		cfg.Server.MediaRoots = strings.Split(v, ",")
	}
	if v := os.Getenv("AV1AN_DRY_RUN"); v != "" {
		cfg.Server.DryRun = strings.EqualFold(v, "true") || v == "1"
	}
	if v := os.Getenv("AV1AN_METRICS_ENABLED"); v != "" {
		cfg.Server.MetricsEnabled = strings.EqualFold(v, "true") || v == "1"
	}
	if v := os.Getenv("AV1AN_REPLACE_ORIGINAL"); v != "" {
		cfg.Server.ReplaceOriginal = strings.EqualFold(v, "true") || v == "1"
	}
	if v := os.Getenv("AV1AN_SERVER_URL"); v != "" {
		cfg.Worker.ServerURL = v
	}
	if v := os.Getenv("AV1AN_NODE_ID"); v != "" {
		cfg.Worker.NodeID = v
	}
	if v := os.Getenv("AV1AN_TRANSPORT"); v != "" {
		cfg.Worker.Transport = v
	}
	if v := os.Getenv("AV1AN_SCRATCH_DIR"); v != "" {
		cfg.Worker.ScratchDir = v
	}
	if v := os.Getenv("AV1AN_SCHEDULE_WINDOWS"); v != "" {
		if wins, err := schedule.ParseCompactWindows(v); err == nil && len(wins) > 0 {
			cfg.Worker.Schedule.Enabled = true
			cfg.Worker.Schedule.Windows = wins
		}
	}
	if v := os.Getenv("AV1AN_SCHEDULE_TZ"); v != "" {
		cfg.Worker.Schedule.Timezone = v
	}
	if v := os.Getenv("WEBHOOK_ENABLED"); v != "" {
		cfg.Hooks.Webhook.Enabled = strings.EqualFold(v, "true") || v == "1"
	}
	if v := os.Getenv("WEBHOOK_URL"); v != "" {
		cfg.Hooks.Webhook.URL = v
	}
	if v := os.Getenv("WEBHOOK_SECRET"); v != "" {
		cfg.Hooks.Webhook.Secret = v
	}
	if v := os.Getenv("NOTIFY_MODE"); v != "" {
		cfg.Hooks.NotifyMode = NotifyMode(strings.ToLower(v))
	}
	if v := os.Getenv("AV1AN_LEASE_TTL_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.Server.LeaseTTLSeconds = n
		}
	}
}

func (s ServerConfig) LeaseTTL() time.Duration {
	return time.Duration(s.LeaseTTLSeconds) * time.Second
}

func (c Config) Sanitized() map[string]any {
	return map[string]any{
		"listen_addr":            c.Server.ListenAddr,
		"db_driver":              c.Server.DBDriver,
		"media_roots":            c.Server.MediaRoots,
		"lease_ttl_seconds":      c.Server.LeaseTTLSeconds,
		"max_concurrent_uploads": c.Server.MaxConcurrentUploads,
		"event_bus_enabled":      c.Server.EventBusURL != "",
		"metrics_enabled":        c.Server.MetricsEnabled,
		"dry_run":                c.Server.DryRun,
		"replace_original":       c.Server.ReplaceOriginal,
		"hooks": map[string]any{
			"notify_mode":      c.Hooks.NotifyMode,
			"sonarr_enabled":   c.Hooks.Sonarr.Enabled && c.Hooks.Sonarr.URL != "",
			"radarr_enabled":   c.Hooks.Radarr.Enabled && c.Hooks.Radarr.URL != "",
			"lidarr_enabled":   c.Hooks.Lidarr.Enabled && c.Hooks.Lidarr.URL != "",
			"jellyfin_enabled": c.Hooks.Jellyfin.Enabled && c.Hooks.Jellyfin.URL != "",
			"webhook_enabled":  c.Hooks.Webhook.Enabled && c.Hooks.Webhook.URL != "",
		},
	}
}
