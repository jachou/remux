# Remux Deployment, Backup & Restore Runbook

This guide documents how to safely build, deploy, back up, and restore `remux-server` using the scripts in [`scripts/`](../scripts/).

---

## 1. Prerequisites

- Docker & Docker Compose v2
- Python 3 (for online WAL-safe SQLite backups via `sqlite3.backup()`)
- A base runtime image tagged `remux:local` (built once from the repository `Dockerfile`, then updated rapidly via thin binary layers using `scripts/redeploy.sh`)
- Recommended host directory layout:
  ```text
  ~/remux-src/          # Git clone of this repository
  ~/remux/
    docker-compose.yml  # Runtime container definition & environment variables
    data/               # Persistent volume mounted at /data in container
      db.sqlite         # Main media, users, devices, settings & collections DB
      telemetry.sqlite  # Isolated WAL-mode playback telemetry DB
      meta/             # Cached metadata & artwork
      subtitle-cache/   # Cached subtitle files
    backups/            # Timestamped WAL-safe backups created by scripts/backup.sh
  ```

---

## 2. Example `docker-compose.yml`

```yaml
services:
  remux:
    image: remux:local
    container_name: remux
    restart: unless-stopped
    ports:
      - "8096:3000"
    environment:
      - RUST_LOG=info,remux_server::request=debug,reqwest_retry=error
      - DISABLE_DHT=true
      # Optional: map private LAN/VPN CIDRs to friendly labels in /telemetry
      # - TELEMETRY_SUBNET_LABELS=192.168.1.0/24=Home,10.0.0.0/24=VPN
    volumes:
      - ./data:/data
    logging:
      driver: "json-file"
      options:
        max-size: "50m"
        max-file: "3"
```

### Key Environment Variables
| Variable | Purpose |
|---|---|
| `RUST_LOG` | Logging filter (`remux_server::request=debug` logs client IP, route, status, and latency per request). |
| `DISABLE_DHT` | Set `true` when using Debrid/HTTP streams without BitTorrent DHT. |
| `TELEMETRY_SUBNET_LABELS` | Comma-separated `CIDR=Label` mappings for the `/telemetry` console (e.g. `192.168.1.0/24=Home,100.64.0.0/10=Tailscale`). Keep host-specific names in `docker-compose.yml`, not in source code. |

---

## 3. Building & Deploying Safely

### Why Memory-Bounded Builds Are Mandatory
Release builds with LTO can consume 6–10+ GiB RAM and trigger host swap storms if unconstrained. **`scripts/build-release.sh`** enforces:
- `--memory=4g --memory-swap=4g` (strict 4 GiB cap, zero swap)
- `--cpus=2` and `-e CARGO_BUILD_JOBS=1`
- `nice -n 10`
- Shared registry cache (`~/.cargo_cache`) and warm `target/release` directory (never pass `CARGO_PROFILE_RELEASE_LTO=off`, which invalidates dependency fingerprints).

### Common Workflows

```bash
# 1. Run targeted tests + build release binary + deploy (aborts if playback is active)
./scripts/redeploy.sh --test telemetry

# 2. Build release binary + deploy
./scripts/redeploy.sh

# 3. Deploy an already-built target/release/remux-server binary
./scripts/redeploy.sh --skip-build

# 4. Build only (no container restart)
./scripts/build-release.sh
```

`scripts/redeploy.sh` automatically:
1. Checks the last 45s of container logs for `/sessions/playing/progress` and aborts unless `--force` is passed.
2. Layers `target/release/remux-server` onto `remux:local`.
3. Recreates the container via `docker compose up -d --force-recreate remux`.
4. Polls `/health` until healthy (30s timeout) and prunes dangling Docker images & builder cache.

---

## 4. Built-In Features & Verification

- **Telemetry Console (`/telemetry`)**:
  - Open from any private LAN/VPN IP (`http://<lan-ip>:8096/telemetry`); public IPs and Cloudflare-proxied requests receive `403 Forbidden`.
  - Backed by isolated `data/telemetry.sqlite` (WAL mode, batched async writes, indefinite retention).
  - Verify guard:
    ```bash
    curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8096/telemetry                            # 200
    curl -s -o /dev/null -w "%{http_code}\n" -H "CF-Connecting-IP: 203.0.113.42" http://127.0.0.1:8096/telemetry # 403
    ```
- **New on Streaming Scheduled Task (`sync_new_on_streaming`)**:
  - Automatically scheduled daily at `04:00` (`0 4 * * *`) to refresh `New on Streaming` and 8 per-service `New on <Service>` collections (Movies + Series premiered in the last 45 days via TMDB Discover).
  - Trigger manually via Jellyfin/Remux Scheduled Tasks API:
    ```bash
    curl -X POST -H "X-Emby-Token: <TOKEN>" http://127.0.0.1:8096/ScheduledTasks/Running/sync_new_on_streaming
    ```
- **AIOStreams Companion Tuning**:
  - Recommended `.env` timeouts in AIOStreams to prevent single-scraper tail stalls while preserving fast scrapes:
    `DEFAULT_TIMEOUT=5000`, `MAX_TIMEOUT=5000`, `DEFAULT_COMET_TIMEOUT=5000`, `DEFAULT_METEOR_TIMEOUT=5000`, `DEFAULT_STREMTHRU_TORZ_TIMEOUT=5000`.

---

## 5. Backups & Full Disaster Recovery

### Create a Live Backup (Safe While Running)
```bash
./scripts/backup.sh
```
Uses Python's `sqlite3.backup()` API so WAL-mode `db.sqlite` and `telemetry.sqlite` are snapshotted consistently without stopping `remux`, and retains the last 14 days by default (`REMUX_BACKUP_KEEP_DAYS`).

### Restore From Backup (Same Host)
```bash
./scripts/restore.sh ~/remux/backups/remux-backup-YYYYMMDD-HHMMSS
```
Stops `remux`, saves `.pre-restore-*` copies of the current DBs, clears stale `-wal`/`-shm` files, restores both DBs, restarts `remux`, and verifies `/health`.

### Fresh-Host Full Rebuild & Restore
1. Clone the repository and build the base Docker image:
   ```bash
   git clone https://github.com/jachou/remux.git ~/remux-src
   cd ~/remux-src && docker build -t remux:local .
   ```
2. Restore `~/remux/docker-compose.yml` and `~/remux/data/{db.sqlite,telemetry.sqlite}` from your latest backup.
3. Start the stack:
   ```bash
   cd ~/remux && docker compose up -d
   ```
4. Verify `/health` (`200 OK`) and `/telemetry` (`200 OK` on LAN).
