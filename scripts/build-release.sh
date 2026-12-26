#!/usr/bin/env bash
# Safely compiles the remux-server release binary (and optional tests) inside a
# memory-bounded Docker container so rustc/LTO cannot exhaust host RAM or swap.
set -euo pipefail

SRC_DIR="${REMUX_SRC_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"
CARGO_CACHE_DIR="${REMUX_CARGO_CACHE:-$HOME/.cargo_cache}"
RUST_IMAGE="${REMUX_RUST_IMAGE:-rust:1.88-bookworm}"
BUILD_MEM="${REMUX_BUILD_MEM:-4g}"
BUILD_CPUS="${REMUX_BUILD_CPUS:-2}"
BUILD_JOBS="${REMUX_BUILD_JOBS:-1}"
TEST_FILTERS=()
SKIP_BUILD=false

while [[ $# -gt 0 ]]; do
  case "$1" in
    --test)
      TEST_FILTERS+=("${2:-}")
      shift 2
      ;;
    --skip-build)
      SKIP_BUILD=true
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--test <filter>] [--skip-build]"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 1
      ;;
  esac
done

mkdir -p "$CARGO_CACHE_DIR"

CMD=""
if [[ ${#TEST_FILTERS[@]} -gt 0 ]]; then
  FILTER_ARGS="$(printf '%q ' "${TEST_FILTERS[@]}")"
  CMD="nice -n 10 cargo test --release --lib -p remux-server -- ${FILTER_ARGS}--nocapture"
fi
if [[ "$SKIP_BUILD" == "false" ]]; then
  BUILD_CMD="nice -n 10 cargo build --release --bin remux-server"
  if [[ -n "$CMD" ]]; then
    CMD="${CMD} && ${BUILD_CMD}"
  else
    CMD="${BUILD_CMD}"
  fi
fi

if [[ -z "$CMD" ]]; then
  echo "Nothing to run (--skip-build without --test)." >&2
  exit 1
fi

echo "==> Running in ${RUST_IMAGE} (mem=${BUILD_MEM}, swap=0, cpus=${BUILD_CPUS}, jobs=${BUILD_JOBS})..."
docker run --rm \
  --memory="${BUILD_MEM}" \
  --memory-swap="${BUILD_MEM}" \
  --cpus="${BUILD_CPUS}" \
  -e CARGO_BUILD_JOBS="${BUILD_JOBS}" \
  -v "${SRC_DIR}:/src" \
  -v "${CARGO_CACHE_DIR}:/usr/local/cargo/registry" \
  -w /src \
  "${RUST_IMAGE}" \
  bash -c "${CMD}"

if [[ "$SKIP_BUILD" == "false" ]]; then
  ls -lh "${SRC_DIR}/target/release/remux-server"
fi
