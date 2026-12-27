#!/usr/bin/env bash
# `POST /dags/{id}/favorite|unfavorite`: 204/409/404 and the `is_favorite` the details route reads.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/favorites-front.log 2>&1 &)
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

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
post() {
  printf '### POST %s -> ' "$1"
  curl -sS -o /tmp/favorites-body.json -w '%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" "$BASE$1"
  [ -s /tmp/favorites-body.json ] && { cat /tmp/favorites-body.json; echo; }
  true
}
detail() {
  printf 'detail=%s\n' "$(curl -sS -H "Authorization: Bearer $REST" "$BASE/api/v2/dags/canary/details" \
    | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["is_favorite"])')"
}

{
  detail
  post /api/v2/dags/canary/favorite
  detail
  post /api/v2/dags/canary/favorite
  post /api/v2/dags/no_such_dag/favorite
  post /api/v2/dags/canary/unfavorite
  detail
  post /api/v2/dags/canary/unfavorite
} > /tmp/favorites-out.txt
cat /tmp/favorites-out.txt
assert_native
