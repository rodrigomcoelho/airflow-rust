#!/usr/bin/env bash
# Multi-team browse reads: XComs, required actions/HITL, audit log eventLogs and the
# non-dashboard deadline reads must match Airflow 3.4.1 byte for byte for SimpleAuthManager
# callers in team A, team B, a Viewer and a team-less Op, answered natively by the front door;
# FAB answers stay unchanged.
#
# Starts its own PostgreSQL and reference api-server with the UI parity fixtures plus the team
# rows, then the Rust front door against the same metadata DB and a port-forward to the reference.
# Needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-browse
PG_PORT="${TEAMS_BROWSE_PG_PORT:-18970}"
REF_PORT="${TEAMS_BROWSE_REF_PORT:-18968}"
RUST_PORT="${TEAMS_BROWSE_RUST_PORT:-18969}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
TMP="$(mktemp -d)"
FRONT=""

stop_front() { [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true; FRONT=""; }
cleanup() {
  stop_front
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

wait_for() {
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$1/api/v2/version" >/dev/null 2>&1 && return
    sleep 1
  done
  echo "$1 did not become healthy" >&2
  docker logs --tail 30 "$NET-api" >&2 || true
  cat "$TMP/front.log" >&2 || true
  exit 1
}

PASSWORDS='{"root":"rootpw","team_a_op":"apw","team_b_op":"bpw","viewer_a":"vpw","op_none":"npw"}'
USERS='root:admin,team_a_op:op:team_a,team_b_op:op:team_b,viewer_a:viewer:team_a,op_none:op'
BUNDLES='[{"name":"ui_parity","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_a"},{"name":"ui_parity_team_b","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_b"}]'
echo "$PASSWORDS" > "$TMP/passwords.json"

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

settings=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
  "AIRFLOW__CORE__MULTI_TEAM=True"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__API__SECRET_KEY=teams-browse-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-browse-harness-secret-teams-browse-harness-secret-br"
  "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLES"
)
env_args=()
for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate && airflow teams create team_a && airflow teams create team_b && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/seed.sql
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/teams.sql
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result, mapped_length) values
  ('30000000-0000-4000-8000-000000000004', '20000000-0000-4000-8000-000000000007',
   'return_value', '{"ok": false}', '2026-01-15 05:01:00+00', false, null);
-- Stored team_name deliberately disagrees with the Dag's current team: list rows show the stored
-- value while authorization follows the Dag.
insert into log (id, dttm, dag_id, task_id, map_index, event, logical_date, run_id, owner,
                 owner_display_name, extra, try_number, task_instance_id, team_name) values
  (960006, '2026-01-15 06:00:10+00', 'ui_parity_healthy', 'extract', -1,
   'task_instance_state_change', '2026-01-15 06:00:00+00',
   'scheduled__2026-01-15T06:00:00+00:00', 'ui-parity', 'UI Parity',
   '{"state": "running"}', 1, '20000000-0000-4000-8000-000000000001', 'team_b');
SQL

stop_front
env "${settings[@]}" PORT="$RUST_PORT" \
  AIRFLOW__RUST_UI__MODE=rust \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_API_METADATA_CHILD="docker exec -i $NET-api python3.13 /opt/airflow/scripts/metadata_child.py" \
  RUST_FALLBACK_LOG="$TMP/fallback" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
FRONT=$!
wait_for "$RUST"

login() {
  curl -sS -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"$2\"}" "$REF/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

enc() {
  python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""))' "$1"
}

call() {
  local base="$1" label="$2" token="$3" path="$4"
  local args=(-sS -o "$TMP/body" -w '%{http_code}')
  [ "$token" = - ] || args+=(-H "Authorization: Bearer $token")
  local status
  status="$(curl "${args[@]}" "$base$path")"
  echo "### $label $path"
  echo "status=$status"
  cat "$TMP/body"
  echo
}

# UI server functions answer with the same body as the reference route for the 200s; only the
# status is compared for refusals (Dioxus and FastAPI encode the error body differently).
ui_call() {
  local base="$1" label="$2" token="$3" path="$4"
  local status
  status="$(curl -sS -o "$TMP/body" -w '%{http_code}' -H "Authorization: Bearer $token" "$base$path")"
  echo "### $label"
  echo "status=$status"
  if [ "$status" = 200 ]; then
    cat "$TMP/body"
    echo
  fi
}

status_call() {
  local base="$1" label="$2" token="$3" path="$4"
  local status
  status="$(curl -sS -o "$TMP/body" -w '%{http_code}' -H "Authorization: Bearer $token" "$base$path")"
  echo "### $label"
  echo "status=$status"
}

RUN_H='scheduled__2026-01-15T06:00:00%2B00:00'
RUN_F='scheduled__2026-01-15T05:00:00%2B00:00'
RUN_S='scheduled__2026-01-15T11:00:00%2B00:00'
RUN_M='scheduled__2026-01-15T07:00:00%2B00:00'
CALLBACK_H='00000000-0000-4000-8000-0000000000d2'
CALLBACK_F='00000000-0000-4000-8000-0000000000d1'

REST_PATHS=(
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=2&offset=1"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?teams=team_a"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?teams=team_b"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?teams=team_a&teams=team_b"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?teams=team_ghost"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=1&offset=1&teams=team_a"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?exclude_internal_keys=true&map_index=-1"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries?teams=team_a"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries?teams=team_b"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries?teams=team_b"
  "/api/v2/dags/missing/dagRuns/x/taskInstances/t/xcomEntries"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/return_value"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/return_value?deserialize=true"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/no_such_key"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries/return_value"
  "/api/v2/dags/~/dagRuns/~/hitlDetails"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/upstreamAssetEvents"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/upstreamAssetEvents"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?limit=1&offset=1"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?teams=team_a"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?teams=team_b"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?teams=team_a&teams=team_b"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?teams=team_ghost"
  "/api/v2/dags/~/dagRuns/~/hitlDetails?order_by=created_at"
  "/api/v2/dags/ui_parity_states/dagRuns/~/hitlDetails"
  "/api/v2/dags/ui_parity_mapped/dagRuns/~/hitlDetails"
  "/api/v2/dags/missing/dagRuns/~/hitlDetails"
  "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/hitlDetails"
  "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails"
  "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails/tries/1"
  "/api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/taskInstances/mapped_hitl/1/hitlDetails"
  "/api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/taskInstances/mapped_hitl/1/hitlDetails/tries/1"
  "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/missing/-1/hitlDetails"
  "/api/v2/eventLogs"
  "/api/v2/eventLogs?limit=2&offset=1&order_by=id"
  "/api/v2/eventLogs?teams=team_a"
  "/api/v2/eventLogs?teams=team_b"
  "/api/v2/eventLogs?teams=team_a&teams=team_b"
  "/api/v2/eventLogs?teams=team_ghost"
  "/api/v2/eventLogs?dag_id=ui_parity_failed"
  "/api/v2/eventLogs?dag_id=missing"
  "/api/v2/eventLogs?cursor="
  "/api/v2/eventLogs?limit=1&order_by=id&cursor="
  "/api/v2/eventLogs?limit=1&order_by=-when&cursor="
  "/api/v2/eventLogs?teams=team_b&order_by=event&cursor="
  "/api/v2/eventLogs?dag_id=ui_parity_failed&order_by=-when&limit=1&cursor="
  "/api/v2/eventLogs?cursor=this-is-not-valid"
  "/api/v2/eventLogs?order_by=extra&cursor="
  "/api/v2/eventLogs/960001"
  "/api/v2/eventLogs/960002"
  "/api/v2/eventLogs/960003"
  "/api/v2/eventLogs/960004"
  "/api/v2/eventLogs/960005"
  "/api/v2/eventLogs/960006"
  "/api/v2/eventLogs/999999"
  "/api/v2/eventLogs/x"
)

probe_rest() {
  local base="$1" who="$2" token="$3" path
  for path in "${REST_PATHS[@]}"; do
    call "$base" "$who" "$token" "$path"
  done
}

cursor_probe() {
  local base="$1" who="$2" token="$3" next previous
  local first="/api/v2/eventLogs?limit=1&order_by=id&cursor="
  call "$base" "$who eventLogs cursor first" "$token" "$first"
  next="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("next_cursor") or "")' < "$TMP/body")"
  [ -n "$next" ] || return 0
  call "$base" "$who eventLogs cursor next" "$token" \
    "/api/v2/eventLogs?limit=1&order_by=id&cursor=$(enc "$next")"
  previous="$(python3 -c 'import json,sys; print(json.load(sys.stdin).get("previous_cursor") or "")' < "$TMP/body")"
  [ -n "$previous" ] || return 0
  call "$base" "$who eventLogs cursor previous" "$token" \
    "/api/v2/eventLogs?limit=1&order_by=id&cursor=$(enc "$previous")"
}

wildcard_paths() {
  cat <<'EOF'
/api/v2/dags/~/dagRuns?limit=100
/api/v2/dags/~/dagRuns?limit=100&state=failed
/api/v2/dags/~/dagRuns?limit=100&run_type=manual
/api/v2/dags/~/dagRuns?limit=100&run_after_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns?limit=100&logical_date_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns?limit=100&start_date_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns?limit=100&end_date_lte=2026-12-31T00:00:00Z
/api/v2/dags/~/dagRuns?limit=100&duration_gte=1
/api/v2/dags/~/dagRuns?limit=100&updated_at_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns?limit=100&conf_contains=x
/api/v2/dags/~/dagRuns?limit=100&dag_version=1
/api/v2/dags/~/dagRuns?limit=100&bundle_version=fixture-1
/api/v2/dags/~/dagRuns?limit=100&teams=team_a
/api/v2/dags/~/dagRuns?limit=100&teams=team_b
/api/v2/dags/~/dagRuns?limit=100&tags=ui-parity
/api/v2/dags/~/dagRuns?limit=100&tags=ui-parity&tags_match_mode=all
/api/v2/dags/~/dagRuns?limit=100&run_id_pattern=scheduled&run_id_prefix_pattern=scheduled
/api/v2/dags/~/dagRuns?limit=100&triggering_user_name_pattern=air&triggering_user_name_prefix_pattern=air
/api/v2/dags/~/dagRuns?limit=100&dag_id_pattern=ui_parity&dag_id_prefix_pattern=ui_parity
/api/v2/dags/~/dagRuns?limit=100&partition_key_pattern=x&partition_key_prefix_pattern=x
/api/v2/dags/~/dagRuns?limit=100&consuming_asset_pattern=x
/api/v2/dags/~/dagRuns?limit=100&partition_date_gte=2026-01-15
/api/v2/dags/~/dagRuns?limit=100&order_by=-updated_at&cursor=
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&state=success
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&task_id=extract
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&map_index=-1
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&run_after_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&logical_date_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&start_date_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&end_date_lte=2026-12-31T00:00:00Z
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&updated_at_gte=2026-01-01T00:00:00Z
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&duration_gte=1
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&task_display_name_pattern=extract&task_display_name_prefix_pattern=ext
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&dag_id_pattern=ui_parity&dag_id_prefix_pattern=ui_parity
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&run_id_pattern=scheduled&run_id_prefix_pattern=scheduled
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&pool=default_pool&pool_name_pattern=default&pool_name_prefix_pattern=def
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&queue=default&queue_name_pattern=default&queue_name_prefix_pattern=def
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&executor=CeleryExecutor
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&version_number=1
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&teams=team_a
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&teams=team_b
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&try_number=1
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&operator=EmptyOperator
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&operator_name_pattern=Empty&operator_name_prefix_pattern=Emp
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&rendered_map_index_pattern=0&rendered_map_index_prefix_pattern=0
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&region_id=00000000-0000-0000-0000-000000000000&region_index=-1
/api/v2/dags/~/dagRuns/~/taskInstances?limit=100&order_by=-start_date&cursor=
/api/v2/dags/canary/dagRuns/~/taskInstances?limit=100&state=success
/api/v2/dags/~/dagRuns/scheduled__2026-01-15T06%3A00%3A00%2B00%3A00/taskInstances?limit=100&state=success
EOF
}

wildcard_probe() {
  local base="$1" who="$2" token="$3" allowed="$4"
  local path
  while IFS= read -r path; do
    call "$base" "$who wildcard" "$token" "$path"
    python3 - "$TMP/body" "$allowed" "$path" <<'PY'
import json, sys
raw = open(sys.argv[1]).read()
allowed = sys.argv[2]
path = sys.argv[3]
try:
    body = json.loads(raw)
except json.JSONDecodeError:
    raise SystemExit(0)
if not isinstance(body, dict):
    raise SystemExit(0)
rows = body.get("dag_runs", body.get("task_instances"))
if rows is None:
    raise SystemExit(0)
if allowed != "*":
    allowed_set = set(filter(None, allowed.split()))
    for row in rows:
        dag = row.get("dag_id")
        assert dag in allowed_set, f"{path}: leaked Dag {dag} to a restricted reader"
if "limit=100" in path:
    assert body.get("total_entries") == len(rows), (
        f"{path}: total_entries {body.get('total_entries')} != {len(rows)}")
PY
  done < <(wildcard_paths)
}

rest_calls() {
  local base="$1"
  probe_rest "$base" admin "$ADMIN"
  probe_rest "$base" team_a_op "$TEAM_A"
  probe_rest "$base" team_b_op "$TEAM_B"
  probe_rest "$base" viewer_a "$VIEWER_A"
  probe_rest "$base" op_none "$OP_NONE"
  wildcard_probe "$base" admin "$ADMIN" "*"
  wildcard_probe "$base" viewer_a "$VIEWER_A" "ui_parity_healthy ui_parity_states ui_parity_partitioned"
  wildcard_probe "$base" team_b_op "$TEAM_B" "ui_parity_failed ui_parity_mapped"
  wildcard_probe "$base" op_none "$OP_NONE" ""
  cursor_probe "$base" admin "$ADMIN"
  cursor_probe "$base" team_a_op "$TEAM_A"
  cursor_probe "$base" team_b_op "$TEAM_B"
  cursor_probe "$base" viewer_a "$VIEWER_A"
  cursor_probe "$base" op_none "$OP_NONE"
}

pair() { printf '%s|%s|%s\n' "$1" "$2" "$3"; }
query_pair() {
  local label="$1" ui="$2" ref="$3" query="$4"
  pair "$label" "$ui?query=$(enc "$query")" "$ref?$query"
}
deadline_pair() {
  local label="$1" dag="$2" run="$3" extra="$4"
  local query="dag_id=$dag&dag_run_id=$run"
  [ -z "$extra" ] || query="$query&$extra"
  local ref_query="$extra"
  pair "$label" "/ui/api/deadlines?query=$(enc "$query")" \
    "/ui/dags/$dag/dagRuns/$run/deadlines${ref_query:+?$ref_query}"
}
calendar_pair() {
  local label="$1" dag="$2" query="$3"
  pair "$label" "/ui/api/calendar/$dag/deadlines?query=$(enc "$query")" \
    "/ui/calendar/$dag/deadlines?$query"
}

ui_pairs() {
  query_pair events-global /ui/api/events /api/v2/eventLogs "limit=100&order_by=id"
  query_pair events-teams /ui/api/events /api/v2/eventLogs "teams=team_b&limit=100&order_by=id"
  query_pair events-dag-filter /ui/api/events /api/v2/eventLogs "dag_id=ui_parity_failed&limit=100&order_by=id"
  query_pair events-cursor /ui/api/events /api/v2/eventLogs "limit=100&order_by=id&cursor="
  query_pair events-cursor-teams /ui/api/events /api/v2/eventLogs "teams=team_b&limit=100&order_by=id&cursor="
  query_pair xcoms-global /ui/api/xcoms /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries "limit=100"
  query_pair xcoms-teams /ui/api/xcoms /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries "teams=team_a&limit=100"
  query_pair xcoms-concrete /ui/api/task_instance/ui_parity_healthy/$RUN_H/extract/xcom_entries /api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries "limit=100"
  query_pair xcoms-failed /ui/api/task_instance/ui_parity_failed/$RUN_F/failing_task/xcom_entries /api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries "limit=100"
  query_pair xcoms-wildcard /ui/api/task_instance/~/~/~/xcom_entries /api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries "limit=100"
  query_pair required-actions-global /ui/api/required_actions /api/v2/dags/~/dagRuns/~/hitlDetails "limit=100"
  query_pair required-actions-teams /ui/api/required_actions /api/v2/dags/~/dagRuns/~/hitlDetails "teams=team_a&limit=100"
  query_pair required-actions-wildcard /ui/api/required_actions/~/~ /api/v2/dags/~/dagRuns/~/hitlDetails "limit=100"
  query_pair required-actions-states /ui/api/required_actions/ui_parity_states/$RUN_S /api/v2/dags/ui_parity_states/dagRuns/$RUN_S/hitlDetails "limit=100"
  query_pair required-actions-mapped /ui/api/required_actions/ui_parity_mapped/$RUN_M /api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/hitlDetails "limit=100"
  query_pair task-pages-hitl-states /ui/api/task_pages/hitl/ui_parity_states /api/v2/dags/ui_parity_states/dagRuns/~/hitlDetails "task_id_prefix_pattern=state_awaiting"
  query_pair task-pages-hitl-wildcard /ui/api/task_pages/hitl/~ /api/v2/dags/~/dagRuns/~/hitlDetails "limit=100"
  pair xcom-entry-healthy "/ui/api/task_instance/ui_parity_healthy/$RUN_H/extract/xcom_entry?key=return_value&map_index=-1" \
    "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/return_value"
  pair xcom-entry-failed "/ui/api/task_instance/ui_parity_failed/$RUN_F/failing_task/xcom_entry?key=return_value&map_index=-1" \
    "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries/return_value"
  deadline_pair deadlines-global-global '~' '~' "order_by=deadline_time&limit=100"
  deadline_pair deadlines-global-teams '~' '~' "teams=team_a&order_by=deadline_time&limit=100"
  deadline_pair deadlines-global-missed '~' '~' "missed=true&order_by=-deadline_time&limit=100"
  deadline_pair deadlines-global-page '~' '~' "order_by=deadline_time&limit=1&offset=1"
  deadline_pair deadlines-healthy ui_parity_healthy "$RUN_H" "order_by=deadline_time"
  deadline_pair deadlines-failed ui_parity_failed "$RUN_F" "order_by=deadline_time"
  deadline_pair deadlines-missing-run ui_parity_healthy missing "order_by=deadline_time"
  deadline_pair deadlines-missing-dag missing '~' "order_by=deadline_time"
  calendar_pair calendar-deadlines-healthy ui_parity_healthy "granularity=daily"
  calendar_pair calendar-deadlines-healthy-hourly ui_parity_healthy "granularity=hourly"
  calendar_pair calendar-deadlines-failed ui_parity_failed "granularity=daily"
  calendar_pair calendar-deadlines-missing missing "granularity=daily"
  calendar_pair calendar-deadlines-wildcard '~' "granularity=daily"
  calendar_pair calendar-deadlines-range ui_parity_healthy \
    "granularity=daily&deadline_time_gte=2026-01-15T00:00:00Z&deadline_time_lte=2026-01-16T00:00:00Z"
}

ui_roles_base() {
  local base="$1" read_body="$2" who token label ui_path ref_path path
  local fn=ui_call
  [ "$read_body" = status ] && fn=status_call
  while IFS='|' read -r label ui_path ref_path; do
    for spec in "admin:$ADMIN" "team_a_op:$TEAM_A" "team_b_op:$TEAM_B" "viewer_a:$VIEWER_A" "op_none:$OP_NONE"; do
      who="${spec%%:*}"
      token="${spec#*:}"
      if [ "$base" = "$RUST" ]; then path="$ui_path"; else path="$ref_path"; fi
      "$fn" "$base" "$who $label" "$token" "$path"
    done
  done < "$TMP/ui_pairs"
}

ui_custom_pairs() {
  pair ti-hitl-states "/ui/api/task_instance/ui_parity_states/$RUN_S/state_awaiting_input/hitl?query=" \
    "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/hitlDetails?task_id=state_awaiting_input&limit=100"
  pair ti-hitl-wildcard "/ui/api/task_instance/~/~/state_awaiting_input/hitl?query=" \
    "/api/v2/dags/~/dagRuns/~/hitlDetails?task_id=state_awaiting_input&limit=100"
  pair ti-hitl-try-states "/ui/api/task_instance/ui_parity_states/$RUN_S/state_awaiting_input/hitl_try?map_index=-1&try_number=1&query=" \
    "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails/tries/1"
  pair ti-hitl-try-wildcard "/ui/api/task_instance/~/~/state_awaiting_input/hitl_try?map_index=-1&try_number=1&query=" \
    "/api/v2/dags/~/dagRuns/~/taskInstances/state_awaiting_input/-1/hitlDetails/tries/1"
  pair callback-logs-healthy "/ui/api/dag_run/ui_parity_healthy/$RUN_H/callbacks/$CALLBACK_H/logs" \
    "/ui/dags/ui_parity_healthy/dagRuns/$RUN_H/callbacks/$CALLBACK_H/logs"
  pair callback-logs-failed "/ui/api/dag_run/ui_parity_failed/$RUN_F/callbacks/$CALLBACK_F/logs" \
    "/ui/dags/ui_parity_failed/dagRuns/$RUN_F/callbacks/$CALLBACK_F/logs"
  pair callback-logs-missing "/ui/api/dag_run/ui_parity_healthy/$RUN_H/callbacks/00000000-0000-4000-8000-00000000ffff/logs" \
    "/ui/dags/ui_parity_healthy/dagRuns/$RUN_H/callbacks/00000000-0000-4000-8000-00000000ffff/logs"
  pair callback-logs-wildcard "/ui/api/dag_run/~/~/callbacks/$CALLBACK_H/logs" \
    "/ui/dags/~/dagRuns/~/callbacks/$CALLBACK_H/logs"
}

ui_custom_base() {
  local base="$1" who token label ui_path ref_path path
  while IFS='|' read -r label ui_path ref_path; do
    for spec in "admin:$ADMIN" "team_a_op:$TEAM_A" "team_b_op:$TEAM_B" "viewer_a:$VIEWER_A" "op_none:$OP_NONE"; do
      who="${spec%%:*}"
      token="${spec#*:}"
      if [ "$base" = "$RUST" ]; then path="$ui_path"; else path="$ref_path"; fi
      status_call "$base" "$who $label" "$token" "$path"
    done
  done < "$TMP/ui_custom_pairs"
}

ADMIN="$(login root rootpw)"
TEAM_A="$(login team_a_op apw)"
TEAM_B="$(login team_b_op bpw)"
VIEWER_A="$(login viewer_a vpw)"
OP_NONE="$(login op_none npw)"

ui_pairs > "$TMP/ui_pairs"
ui_custom_pairs > "$TMP/ui_custom_pairs"

: > "$TMP/fallback"
rest_calls "$REF" > "$TMP/rest-ref"
rest_calls "$RUST" > "$TMP/rest-rust"
diff "$TMP/rest-ref" "$TMP/rest-rust"
echo "teams-browse REST: $(grep -c '^###' "$TMP/rest-ref") answers identical"

ui_roles_base "$REF" body > "$TMP/ui-ref"
ui_roles_base "$RUST" body > "$TMP/ui-rust"
diff "$TMP/ui-ref" "$TMP/ui-rust"
echo "teams-browse UI: $(grep -c '^###' "$TMP/ui-ref") answers match 3.4.1"

ui_custom_base "$REF" > "$TMP/ui-custom-ref"
ui_custom_base "$RUST" > "$TMP/ui-custom-rust"
diff "$TMP/ui-custom-ref" "$TMP/ui-custom-rust"
echo "teams-browse UI custom DTO statuses: $(grep -c '^###' "$TMP/ui-custom-ref") match 3.4.1"

if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware browse reads to the original:" >&2
  cat "$TMP/fallback" >&2
  exit 1
fi
echo "teams-browse Simple: 0 fallbacks"

# FAB has no teams: its answers must stay unchanged for the same REST reads.
stop_front
docker rm -f "$NET-api" >/dev/null 2>&1 || true
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  -e AIRFLOW__API__SECRET_KEY=teams-browse-harness \
  -e AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  -e AIRFLOW__API_AUTH__JWT_SECRET=teams-browse-harness-secret-teams-browse-harness-secret-br \
  -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'airflow db migrate && airflow users create --username fab_admin --role Admin --firstname Fab --lastname Admin --email fab@example.com --password fabpw && airflow users create --username fab_viewer --role Viewer --firstname Fab --lastname Viewer --email fabv@example.com --password fabvpw && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"
env \
  AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  AIRFLOW__API__SECRET_KEY=teams-browse-harness \
  AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  AIRFLOW__API_AUTH__JWT_SECRET=teams-browse-harness-secret-teams-browse-harness-secret-br \
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
  PORT="$RUST_PORT" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_API_METADATA_CHILD="docker exec -i $NET-api python3.13 /opt/airflow/scripts/metadata_child.py" \
  RUST_FALLBACK_LOG="$TMP/fallback-fab" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front-fab.log" 2>&1 &
FRONT=$!
wait_for "$RUST"
FAB_ADMIN="$(login fab_admin fabpw)"
FAB_VIEWER="$(login fab_viewer fabvpw)"
{
  probe_rest "$REF" fab_admin "$FAB_ADMIN"
  probe_rest "$REF" fab_viewer "$FAB_VIEWER"
} > "$TMP/ref-fab"
{
  probe_rest "$RUST" fab_admin "$FAB_ADMIN"
  probe_rest "$RUST" fab_viewer "$FAB_VIEWER"
} > "$TMP/rust-fab"
diff "$TMP/ref-fab" "$TMP/rust-fab"
echo "teams-browse FAB: $(grep -c '^###' "$TMP/ref-fab") answers unchanged"
