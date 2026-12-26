#!/usr/bin/env bash
# Phase 8: the 3.4.1 UI is served by the native api-server from the reference image's dist. The
# fixture is copied once with `docker cp`; both sides must answer the same shell, assets and 404.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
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
FALLBACK_LOG="/tmp/ui-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_UI_DIST="$DIST" RUST_FALLBACK_LOG="$FALLBACK_LOG" AIRFLOW__RUST_UI__MODE=react sh scripts/run-rust-server.sh > /tmp/ui-front.log 2>&1 &)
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

# Conditional GET using whatever ETag the side under test returns; both must answer 304.
fetch_304() {
  local label="$1" path="$2"
  local etag status
  etag=$(curl -sS -D - -o /dev/null "$BASE$path" | tr -d '\r' |
    awk -F': ' 'tolower($1) == "etag" { print $2 }')
  status=$(curl -sS -o /tmp/ui-304.bin -w '%{http_code}|%{size_download}' \
    -H "If-None-Match: $etag" "$BASE$path")
  printf '%s|etag=%s|%s\n' "$label" "$([ -n "$etag" ] && echo yes || echo no)" "$status"
}

fetch_header() {
  local label="$1" path="$2" name="$3"
  local value
  value=$(curl -sS -D - -o /dev/null "$BASE$path" | tr -d '\r' |
    awk -F': ' -v wanted="$name" 'tolower($1) == wanted { print $2 }')
  case "$name" in
    etag) value=$(printf '%s' "$value" | sed -E 's/[0-9]+(\.[0-9]+)?-/<mtime>-/') ;;
    last-modified)
      if printf '%s' "$value" | grep -Eq '^[A-Za-z]{3}, [0-9]{2} [A-Za-z]{3} [0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} [Gg][Mm][Tt]$'; then
        value='<http-date>'
      fi
      ;;
  esac
  printf '%s|%s\n' "$label" "$value"
}

{
  fetch shell /ui/
  fetch shell-without-slash /ui
  fetch shell-fallback /ui/does/not/exist
  fetch icon /static/pin_32.png
  fetch bundle "/static/assets/$ASSET"
  fetch missing /static/nope.js
  fetch traversal /static/../apache/airflow/config
  fetch languages /static/i18n/languages.json
  fetch locale-en-common /static/i18n/locales/en/common.json
  fetch locale-en-common-v '/static/i18n/locales/en/common.json?v=3.4.1'
  fetch locale-en-dag /static/i18n/locales/en/dag.json
  fetch locale-ar-common /static/i18n/locales/ar/common.json
  fetch locale-he-components /static/i18n/locales/he/components.json
  fetch locale-de-dags /static/i18n/locales/de/dags.json
  fetch locale-zh-cn-tasks /static/i18n/locales/zh-CN/tasks.json
  fetch locale-zh-tw-hitl /static/i18n/locales/zh-TW/hitl.json
  fetch locale-missing /static/i18n/locales/en/nope.json
  fetch locale-unknown /static/i18n/locales/xx/common.json
  fetch_304 locale-conditional /static/i18n/locales/ar/common.json
  fetch auth-static-icon /auth/static/pin_32.png
  fetch auth-static-css /auth/static/appbuilder/css/bootstrap.min.css
  fetch auth-static-main-css /auth/static/dist/main.a6150ce6ec0f36ec794e.css
  fetch auth-static-main-js /auth/static/dist/main.a6150ce6ec0f36ec794e.js
  fetch auth-static-manifest /auth/static/dist/manifest.json
  fetch auth-static-font /auth/static/appbuilder/css/webfonts/fa-solid-900.woff2
  fetch auth-static-missing /auth/static/nope
  fetch auth-static-traversal /auth/static/../apache/airflow/config
  fetch_304 auth-static-conditional /auth/static/pin_32.png
  fetch_header auth-static-type /auth/static/pin_32.png content-type
  fetch_header auth-static-disposition /auth/static/pin_32.png content-disposition
  fetch_header auth-static-cache /auth/static/pin_32.png cache-control
  fetch_header auth-static-etag /auth/static/pin_32.png etag
  fetch_header auth-static-css-vary /auth/static/appbuilder/css/bootstrap.min.css vary
  fetch_header auth-static-icon-vary /auth/static/pin_32.png vary
} > /tmp/ui-out.txt
if [ "$MODE" = "--rust" ] && grep -Eq '^GET /static/i18n' "$FALLBACK_LOG"; then
  echo "i18n routes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
if [ "$MODE" = "--rust" ] && grep -Eq '^GET /auth/static' "$FALLBACK_LOG"; then
  echo "FAB static routes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/ui-out.txt
