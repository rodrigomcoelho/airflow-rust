#!/usr/bin/env bash
# `/plugins` and `/providers`: the Python-defined metadata through the API child, the pagination
# defaults, the FAB view authorization and the invalid query 422s.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/plugins-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/plugins-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/run-original-cli.sh users create --username plugin_viewer --firstname Plugin \
  --lastname Viewer --email plugin@example.com --role Viewer --password pluginpw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"plugin_viewer","password":"pluginpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')
REST="$(cat .dev-token)"

call() {
  local label="$1" path="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/plugins-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/plugins-body.json 2>/dev/null || cat /tmp/plugins-body.json
  echo
}

{
  call plugins /api/v2/plugins
  call plugins-limit '/api/v2/plugins?limit=1'
  call plugins-page '/api/v2/plugins?limit=1&offset=1'
  call import-errors /api/v2/plugins/importErrors
  call import-errors-query '/api/v2/plugins/importErrors?limit=1&order_by=nope&unknown=x'
  call providers /api/v2/providers
  call providers-page '/api/v2/providers?limit=2&offset=1'
  call providers-clamped '/api/v2/providers?limit=1000'
  call plugins-viewer /api/v2/plugins "$VIEWER"
  call import-errors-viewer /api/v2/plugins/importErrors "$VIEWER"
  call providers-viewer /api/v2/providers "$VIEWER"
  call plugins-invalid '/api/v2/plugins?limit=-1'
  call providers-invalid '/api/v2/providers?offset=x'
  printf '### no-token\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/plugins"
  printf '### no-token-import-errors\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/plugins/importErrors"
} > /tmp/plugins-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET /api/v2/plugins/importErrors' "$FALLBACK_LOG"; then
    echo "plugin import errors fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/plugins-out.txt
