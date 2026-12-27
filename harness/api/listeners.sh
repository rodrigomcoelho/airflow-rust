#!/usr/bin/env bash
# Plugin listeners of API writes, A/B: the same manual state changes and asset event go to the
# original and to the front door, and a listener plugin records what it was given and what another
# database connection saw while it ran. The front door must call nothing on the original.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
PLUGIN=plugins/harness_listener.py
RECORD=logs/harness_listener.jsonl
FALLBACK_LOG=/tmp/listeners-fallback.log
TMP="$(mktemp -d)"
apiserver() {
  $COMPOSE restart airflow-apiserver >/dev/null 2>&1
  $COMPOSE up -d --wait --wait-timeout 300 airflow-apiserver >/dev/null 2>&1
}
cleanup() {
  kill_own target/debug/run-original-stack
  rm -rf "$TMP" "$PLUGIN" "$RECORD"
  apiserver
  $COMPOSE start airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p plugins logs
cp harness/api/fixtures/listener_plugin.py "$PLUGIN"
: > "$RECORD"
chmod 666 "$RECORD"
apiserver

# `side BASE OUT`: reset, seed the same rows on the original, send the writes to BASE.
side() {
  local base="$1" out="$2" token
  sh scripts/db-reset.sh >/dev/null
  $COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null 2>&1
  token="$(cat .dev-token)"
  local day=1 run
  for run in l1 l2 l3; do
    curl -fsS -o /dev/null -X POST -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-11-0${day}T00:00:00Z\"}" \
      http://localhost:8080/api/v2/dags/canary/dagRuns
    day=$((day + 1))
  done
  # One running task per run, the others pending.
  psql_q "update task_instance t set state = 'running', start_date = '2026-11-01T00:00:00Z'
          where dag_id = 'canary' and task_id = (select min(task_id) from task_instance x
            where x.dag_id = 'canary' and x.run_id = t.run_id)" >/dev/null
  local first last asset
  first="$(psql_q "select min(task_id) from task_instance where dag_id = 'canary'")"
  last="$(psql_q "select max(task_id) from task_instance where dag_id = 'canary'")"
  asset="$(psql_q "select id from asset order by id limit 1")"
  : > "$RECORD"
  send() {
    printf '%s %s %s ' "$1" "$2" "$3"
    curl -sS -o /dev/null -w '%{http_code}\n' -X "$1" -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' -d "$3" "$base$2"
  }
  {
    send PATCH /api/v2/dags/canary/dagRuns/l1 '{"state":"success","note":"run note"}'
    send PATCH /api/v2/dags/canary/dagRuns '{"actions":[{"action":"update","entities":[{"dag_run_id":"l2","state":"failed"}]}]}'
    send PATCH "/api/v2/dags/canary/dagRuns/l3/taskInstances/$first" '{"new_state":"failed","note":"ti note"}'
    send PATCH "/api/v2/dags/canary/dagRuns/l3/taskInstances/$first/dry_run" '{"new_state":"success"}'
    send PATCH "/api/v2/dags/canary/dagRuns/l3/taskInstances/$last" '{"new_state":"skipped"}'
    send PATCH /api/v2/dags/canary/dagRuns/l3/taskInstances "{\"actions\":[{\"action\":\"update\",\"entities\":[{\"task_id\":\"$first\",\"new_state\":\"success\"}]}]}"
    send PATCH "/api/v2/dags/canary/dagRuns/l3/taskInstances/$first" '{"note":"only a note"}'
    send POST /api/v2/assets/events "{\"asset_id\":$asset,\"extra\":{\"k\":1}}"
    send POST /api/v2/assets/events '{"asset_id":999999}'
    echo '--- listeners'
    # The bundled example listener shares the log; only the harness plugin writes the record.
    cat "$RECORD"
  } > "$out"
}

side http://localhost:8080 "$TMP/original"

rm -f "$FALLBACK_LOG"
kill_own target/debug/run-original-stack
(PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/listeners-front.log 2>&1 &)
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
side http://localhost:18080 "$TMP/rust"

cat "$TMP/original"
grep -q '"hook": "on_dag_run_failed"' "$TMP/original" || { echo "FAIL: the original recorded no hook" >&2; exit 1; }
diff "$TMP/original" "$TMP/rust" || { echo "FAIL: listeners differ" >&2; exit 1; }
[ ! -s "$FALLBACK_LOG" ] || { echo "FAIL: proxied:"; cat "$FALLBACK_LOG"; exit 1; }
echo "PASS: $(grep -c '"hook"' "$TMP/rust") listener calls match, nothing proxied"
