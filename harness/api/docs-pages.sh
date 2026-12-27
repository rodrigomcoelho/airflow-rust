#!/usr/bin/env bash
# `/openapi.json`, `/docs`, `/docs/oauth2-redirect` and `/redoc` on the original and on the Rust front
# door: same status, content type and bytes, with the default configuration and with the two
# settings that change them.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FALLBACK_LOG=/tmp/docs-pages-fallback.log
OUT="$(mktemp -d)"
rm -f "$FALLBACK_LOG"
kill_own target/debug/run-original-stack
trap 'kill_own target/debug/run-original-stack; rm -rf "$OUT"' EXIT

front() { # front <path prefix> <env...>
  local prefix="$1"
  shift
  kill_own target/debug/run-original-stack
  (env PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" "$@" sh scripts/run-rust-server.sh > /tmp/docs-pages-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "http://localhost:18080$prefix/api/v2/version" || true)
    [ "$code" = "200" ] && return
    sleep 2
  done
  echo "the front door did not become healthy" >&2
  exit 1
}

# One line of status and content type, then the body. Unauthenticated, like a browser's first visit.
fetch() {
  local path
  for path in /openapi.json /docs /docs/oauth2-redirect /redoc; do
    curl -s -m 30 -w '\n%{http_code} %{content_type}\n' "$1$path"
    curl -s -m 30 -I -o /dev/null -w 'HEAD %{http_code} %{content_type} %header{content-length}\n' "$1$path"
  done
}

compare() {
  grep -q '"openapi":"3.1.0"' "$OUT/$1-original"
  grep -q 'SwaggerUIBundle' "$OUT/$1-original"
  cmp "$OUT/$1-original" "$OUT/$1-rust" || {
    diff <(tr ',' '\n' < "$OUT/$1-original") <(tr ',' '\n' < "$OUT/$1-rust") | head -20
    echo "$1: different" >&2
    exit 1
  }
  echo "$1: identical, $(wc -c < "$OUT/$1-rust") bytes"
}

front ""
fetch http://localhost:8080 > "$OUT/default-original"
fetch http://localhost:18080 > "$OUT/default-rust"
compare default

# A second reference api-server in the same container, with the two settings changed.
SETTINGS="AIRFLOW__API__BASE_URL=http://localhost/airflow AIRFLOW__API__FALLBACK_PAGE_LIMIT=7"
$COMPOSE exec -T airflow-apiserver env $SETTINGS bash -c '
  timeout 300 airflow api-server --port 8099 --workers 1 >/tmp/docs-pages.log 2>&1 &
  server=$!
  for _ in $(seq 1 120); do
    curl -sf -o /dev/null http://localhost:8099/openapi.json && break
    sleep 1
  done
  for path in /openapi.json /docs /docs/oauth2-redirect /redoc; do
    curl -s -m 30 -w "\n%{http_code} %{content_type}\n" "http://localhost:8099$path"
    curl -s -m 30 -I -o /dev/null -w "HEAD %{http_code} %{content_type} %header{content-length}\n" "http://localhost:8099$path"
  done
  kill $server
  wait $server || true' > "$OUT/changed-original"
# shellcheck disable=SC2086
front /airflow $SETTINGS
fetch http://localhost:18080/airflow > "$OUT/changed-rust"
grep -q '"servers":\[{"url":"/airflow"}\]' "$OUT/changed-original"
compare changed

[ ! -s "$FALLBACK_LOG" ] || { echo "the front door reached the original:" >&2; cat "$FALLBACK_LOG" >&2; exit 1; }
