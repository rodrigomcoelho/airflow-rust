#!/usr/bin/env bash
# Phase 8: the 3.4.1 UI is served by the native api-server from the reference image's dist. The
# fixture is copied once with `docker cp`; both sides must answer the same shell, assets and 404.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DIST=/tmp/airflow-ui-dist

if [ ! -d "$DIST" ]; then
  container=$($COMPOSE ps -q airflow-apiserver)
  src=$($COMPOSE exec -T airflow-apiserver python -c \
    'import airflow, os; print(os.path.join(os.path.dirname(airflow.__file__), "ui", "dist"))' | tr -d '\r')
  rm -rf "$DIST"
  docker cp "$container:$src/." "$DIST" >/dev/null
fi
ASSET=$(cd "$DIST/assets" && ls index-*.js | head -1)

BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 RUST_UI_DIST="$DIST" AIRFLOW__RUST_UI__MODE=react sh scripts/run-rust-server.sh > /tmp/ui-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

fetch() {
  local label="$1" path="$2"
  local file=/tmp/ui-fetch.bin
  local meta
  meta=$(curl -sS -o "$file" -w '%{http_code}|%{content_type}|%{size_download}' "$BASE$path")
  printf '%s|%s|%s\n' "$label" "$meta" "$(shasum -a 256 "$file" | cut -d' ' -f1)"
}

{
  fetch shell /ui/
  fetch shell-without-slash /ui
  fetch shell-fallback /ui/does/not/exist
  fetch icon /static/pin_32.png
  fetch bundle "/static/assets/$ASSET"
  fetch missing /static/nope.js
  fetch traversal /static/../apache/airflow/config
} > /tmp/ui-out.txt
cat /tmp/ui-out.txt
