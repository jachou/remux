#!/usr/bin/env bash
# Restores db.sqlite and telemetry.sqlite from a backup directory created by
# scripts/backup.sh, preserving a .pre-restore copy of the current DBs.
set -euo pipefail

DEPLOY_DIR="${REMUX_DEPLOY_DIR:-$HOME/remux}"
CONTAINER_NAME="${REMUX_CONTAINER_NAME:-remux}"
HEALTH_URL="${REMUX_HEALTH_URL:-http://127.0.0.1:8096/health}"

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <backup_directory>" >&2
  echo "Available backups:" >&2
  ls -1d "${DEPLOY_DIR}/backups"/remux-backup-* 2>/dev/null || echo "  (none)" >&2
  exit 1
fi

SRC="$1"
if [[ ! -f "${SRC}/db.sqlite" ]]; then
  echo "ERROR: ${SRC}/db.sqlite not found." >&2
  exit 1
fi

echo "==> Stopping ${CONTAINER_NAME}..."
(cd "${DEPLOY_DIR}" && docker compose stop "${CONTAINER_NAME}")

STAMP="$(date +%Y%m%d-%H%M%S)"
for db_name in db.sqlite telemetry.sqlite; do
  if [[ -f "${SRC}/${db_name}" ]]; then
    if [[ -f "${DEPLOY_DIR}/data/${db_name}" ]]; then
      cp "${DEPLOY_DIR}/data/${db_name}" "${DEPLOY_DIR}/data/${db_name}.pre-restore-${STAMP}"
    fi
    rm -f "${DEPLOY_DIR}/data/${db_name}-wal" "${DEPLOY_DIR}/data/${db_name}-shm"
    cp "${SRC}/${db_name}" "${DEPLOY_DIR}/data/${db_name}"
    echo "  restored ${db_name}"
  fi
done

echo "==> Starting ${CONTAINER_NAME}..."
(cd "${DEPLOY_DIR}" && docker compose up -d "${CONTAINER_NAME}")

echo "==> Waiting for ${HEALTH_URL}..."
for i in $(seq 1 30); do
  if curl -fsS "${HEALTH_URL}" >/dev/null 2>&1; then
    echo "==> Restore complete and healthy!"
    exit 0
  fi
  sleep 1
done

echo "ERROR: ${CONTAINER_NAME} failed health check after restore." >&2
docker logs --tail 40 "${CONTAINER_NAME}" >&2 || true
exit 1
