# Av1an Cluster Orchestrator — Implementation Plan (Go)

## Stack & Goals
- **Language:** Go (static single binary) for `server` and `worker` modes in one container image (Podman Quadlet friendly).
- **Storage & Queue:** SQLite (WAL mode + fenced lease tokens, e.g., `modernc.org/sqlite` or `mattn/go-sqlite3`) for whole-file job state.
- **Transports:** Pluggable `http` (Range `GET` + staged upload, default for stateless/remote workers) and `local-mount` (zero-upload-hop swap on shared mounts).
- **Hooks:** Built-in Sonarr/Radarr/Lidarr + Jellyfin notifiers; optional **default-off** n8n/HMAC-signed webhook sink (`NOTIFY_MODE=builtin|webhook|both`).
- **WebUI:** Embedded static UI (`embed.FS`) using paginated server queries + SSE/polling to avoid large-DOM memory leaks.

## Layout & UI Spec (Stitch `DESIGN_V2`)
1. **Top Telemetry Bar:** Cluster health, active worker count, queued/done/failed counters, total GiB saved.
2. **Worker Pool Strip:** Node cards (`node_id`, transport mode, encoder/CPU quota, active job, heartbeat age).
3. **Paginated Queue Table:** States (`queued`, `encoding`, `verifying`, `swapping`, `notifying`, `done`, `failed`), retry/cancel/log actions.
4. **Hooks & Config Drawer:** Built-in `*arr`/Jellyfin toggles and `webhook.enabled` (default `false`).

## Phases
1. **Go Module & SQLite Lease Engine (`internal/queue`):** Atomic `POST /v1/leases`, heartbeat TTL expiry, fenced `commit` / `fail` + Go unit tests.
2. **Transport Layer (`internal/transport`):** HTTP Range streaming & staged upload verification (`ffprobe`) + `local-mount` atomic rename.
3. **Hook Dispatcher (`internal/hooks`):** Decoupled from swap commit; independent `hook_status` retries.
4. **Single-Image Quadlet & Embedded UI:** `cmd/av1an-cluster` (`server` / `worker`), `embed.FS` dashboard, and smoke tests.
