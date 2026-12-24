#!/usr/bin/env bash
# Creates a consistent online SQLite backup (WAL-safe via Python sqlite3.backup)
# of db.sqlite, telemetry.sqlite, and docker-compose.yml.
set -euo pipefail

DEPLOY_DIR="${REMUX_DEPLOY_DIR:-$HOME/remux}"
BACKUP_ROOT="${REMUX_BACKUP_DIR:-${DEPLOY_DIR}/backups}"
KEEP_DAYS="${REMUX_BACKUP_KEEP_DAYS:-14}"
STAMP="$(date +%Y%m%d-%H%M%S)"
DEST="${BACKUP_ROOT}/remux-backup-${STAMP}"

mkdir -p "${DEST}"

echo "==> Backing up Remux data to ${DEST}..."
python3 - "${DEPLOY_DIR}/data" "${DEST}" <<'PY'
import os, sqlite3, sys

src_dir, dst_dir = sys.argv[1], sys.argv[2]
for db_name in ("db.sqlite", "telemetry.sqlite"):
    src_path = os.path.join(src_dir, db_name)
    if not os.path.exists(src_path):
        print(f"  skip {db_name} (not found)")
        continue
    dst_path = os.path.join(dst_dir, db_name)
    src = sqlite3.connect(src_path)
    dst = sqlite3.connect(dst_path)
    with dst:
        src.backup(dst)
    dst.close()
    src.close()
    size_mb = os.path.getsize(dst_path) / (1024 * 1024)
    print(f"  backed up {db_name} ({size_mb:.1f} MB)")
PY

if [[ -f "${DEPLOY_DIR}/docker-compose.yml" ]]; then
  cp "${DEPLOY_DIR}/docker-compose.yml" "${DEST}/docker-compose.yml"
fi

echo "==> Pruning backups older than ${KEEP_DAYS} days..."
find "${BACKUP_ROOT}" -maxdepth 1 -type d -name "remux-backup-*" -mtime "+${KEEP_DAYS}" -exec rm -rf {} + 2>/dev/null || true

echo "==> Backup complete: ${DEST}"
ls -lh "${DEST}"
