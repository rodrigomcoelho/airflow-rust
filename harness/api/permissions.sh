#!/usr/bin/env bash
# FAB authorization: a Viewer user must read what the reference lets it read and get the same 403
# `{"detail":"Forbidden"}` on the rest. The admin/dev token is covered by the corpus.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/permissions-front.log 2>&1 &)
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
sh scripts/run-original-cli.sh users create --username viewer_user --firstname Viewer \
  --lastname User --email viewer@example.com --role Viewer --password viewerpw >/dev/null 2>&1
TOKEN=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"viewer_user","password":"viewerpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys;print(json.load(sys.stdin)["access_token"])')

check() {
  local spec="$1" body="${2:-}"
  local method="${spec%% *}" path="${spec#* }"
  local code
  if [ -n "$body" ]; then
    code=$(curl -sS -o /tmp/permissions-body.json -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d "$body" "$BASE$path")
  else
    code=$(curl -sS -o /tmp/permissions-body.json -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $TOKEN" "$BASE$path")
  fi
  printf '%s -> %s' "$spec" "$code"
  [ "$code" = "403" ] && printf ' %s' "$(cat /tmp/permissions-body.json)"
  printf '\n'
}

{
  check 'GET /api/v2/dags'
  check 'GET /api/v2/dags/canary'
  check 'GET /api/v2/dags/canary/details'
  check 'GET /api/v2/dags/canary/tasks'
  check 'GET /api/v2/dags/canary/dagVersions'
  check 'GET /api/v2/dags/canary/dagRuns'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/bash/xcomEntries'
  check 'GET /api/v2/dags/~/dagRuns/~/hitlDetails'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/hitlDetails'
  check 'GET /api/v2/dagSources/canary'
  check 'GET /api/v2/dagStats'
  check 'GET /api/v2/dagTags'
  check 'GET /api/v2/dagBundles'
  check 'GET /api/v2/dagBundles/canary'
  check 'GET /api/v2/dagBundles/canary/files'
  check 'GET /ui/dagBundles/count'
  check 'GET /api/v2/dagWarnings'
  check 'PATCH /api/v2/dags/canary' '{}'
  check 'POST /api/v2/dags/canary/dagRuns' '{}'
  check 'POST /api/v2/dags/canary/favorite'
  check 'POST /api/v2/dags/canary/unfavorite'
  check 'GET /api/v2/variables'
  check 'POST /api/v2/variables' '{}'
  check 'GET /api/v2/connections'
  check 'GET /api/v2/config'
  check 'GET /api/v2/eventLogs'
  check 'GET /api/v2/pools'
  check 'POST /api/v2/pools' '{}'
  check 'GET /api/v2/assets'
  check 'GET /api/v2/assets/aliases'
  check 'GET /api/v2/backfills?dag_id=canary'
  check 'GET /api/v2/importErrors'
  check 'GET /api/v2/jobs'
  printf 'no-token /api/v2/dags -> %s\n' \
    "$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/api/v2/dags")"
} > /tmp/permissions-out.txt
cat /tmp/permissions-out.txt
