#!/usr/bin/env bash
# Safe zero-surprise redeploy script for remux:
#  1. Refuses to interrupt active playback unless --force is passed
#  2. Optionally compiles target/release/remux-server under a 4GB no-swap cap
#  3. Layers the binary onto remux:local and recreates the container
#  4. Waits for /health and prunes dangling Docker layers/builder cache
set -euo pipefail

SRC_DIR="${REMUX_SRC_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
DEPLOY_DIR="${REMUX_DEPLOY_DIR:-$HOME/remux}"
CONTAINER_NAME="${REMUX_CONTAINER_NAME:-remux}"
IMAGE_TAG="${REMUX_IMAGE_TAG:-remux:local}"
HEALTH_URL="${REMUX_HEALTH_URL:-http://127.0.0.1:8096/health}"

SKIP_BUILD=false
FORCE=false
TEST_FILTER=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build)
      SKIP_BUILD=true
      shift
      ;;
    --force)
      FORCE=true
      shift
      ;;
    --test)
      TEST_FILTER="${2:-}"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 [--skip-build] [--force] [--test <filter>]"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

if [[ ! -f "${DEPLOY_DIR}/docker-compose.yml" ]]; then
  echo "ERROR: ${DEPLOY_DIR}/docker-compose.yml not found (set REMUX_DEPLOY_DIR)." >&2
  exit 1
fi

if [[ "$SKIP_BUILD" == "false" ]]; then
  if [[ -n "$TEST_FILTER" ]]; then
    "${SRC_DIR}/scripts/build-release.sh" --test "$TEST_FILTER"
  else
    "${SRC_DIR}/scripts/build-release.sh"
  fi
fi

BIN_PATH="${SRC_DIR}/target/release/remux-server"
if [[ ! -x "$BIN_PATH" ]]; then
  echo "ERROR: Release binary not found or not executable at ${BIN_PATH}" >&2
  exit 1
fi

if [[ "$FORCE" == "false" ]] && docker ps --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
  if docker logs --since 45s "${CONTAINER_NAME}" 2>&1 | grep -qi "/sessions/playing/progress"; then
    echo "ABORT: Active playback detected in the last 45s. Re-run with --force to interrupt." >&2
    exit 2
  fi
fi

echo "==> Layering ${BIN_PATH} onto ${IMAGE_TAG}..."
WORKDIR="$(docker inspect --format '{{.Config.WorkingDir}}' "${IMAGE_TAG}" 2>/dev/null || echo "/app")"
TMP_CTX="$(mktemp -d)"
trap 'rm -rf "$TMP_CTX"' EXIT
cp "$BIN_PATH" "${TMP_CTX}/remux-server"
cat > "${TMP_CTX}/Dockerfile" <<EOF
FROM ${IMAGE_TAG}
COPY remux-server ${WORKDIR}/remux-server
EOF
docker build -q -t "${IMAGE_TAG}" "${TMP_CTX}"

echo "==> Recreating ${CONTAINER_NAME} via docker compose..."
(cd "${DEPLOY_DIR}" && docker compose up -d --force-recreate "${CONTAINER_NAME}")

echo "==> Waiting for ${HEALTH_URL}..."
for i in $(seq 1 30); do
  if curl -fsS "${HEALTH_URL}" >/dev/null 2>&1; then
    echo "==> Healthy after ${i}s!"
    docker image prune -f >/dev/null 2>&1 || true
    docker builder prune -f >/dev/null 2>&1 || true
    docker ps --filter "name=^/${CONTAINER_NAME}$" --format "table {{.Names}}\t{{.Status}}"
    exit 0
  fi
  sleep 1
done

echo "ERROR: ${CONTAINER_NAME} did not become healthy within 30s. Recent logs:" >&2
docker logs --tail 40 "${CONTAINER_NAME}" >&2 || true
exit 1
