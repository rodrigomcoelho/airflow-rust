#!/usr/bin/env bash
# Multi-team graph reads: grid, graph structure, task-instance and asset dependencies, calendar
# and Dag code/version reads must match Airflow 3.4.1 byte for byte for SimpleAuthManager callers
# in team A, team B, a Viewer and a team-less Op, answered natively by the front door; FAB answers
# stay unchanged.
#
# Starts its own PostgreSQL and reference api-server with the UI parity fixtures plus the team
# rows and serialized DAGs, then the Rust front door against the same metadata DB and a
# port-forward to the reference. Needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-graphs
PG_PORT="${TEAMS_GRAPHS_PG_PORT:-18990}"
REF_PORT="${TEAMS_GRAPHS_REF_PORT:-18988}"
RUST_PORT="${TEAMS_GRAPHS_RUST_PORT:-18989}"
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
  "AIRFLOW__API__SECRET_KEY=teams-graphs-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-graphs-harness-secret-teams-graphs-harness-secret-br"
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
  -v "$PWD/harness/ui-parity/fixtures/dags:/opt/airflow/dags:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate && airflow teams create team_a && airflow teams create team_b && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/seed.sql
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/teams.sql

# Serialize each fixture DAG with the image's own parser and store its Dag Code, like
# `harness/ui-parity/scripts/seed.sh`. A harness-only trigger dependency from the team-B failure
# Dag to the team-B mapped Dag makes the scheduling graph carry nodes from both teams.
DAGS=(ui_parity_healthy ui_parity_failed ui_parity_states ui_parity_mapped)
for dag in "${DAGS[@]}"; do
  docker exec "$NET-api" python3 /opt/airflow/scripts/dagproc_child.py \
    --file "/opt/airflow/dags/$dag.py" \
    --bundle-path /opt/airflow/dags \
    --bundle-name ui_parity > "$TMP/$dag.out" 2> "$TMP/$dag.err" || {
      echo "teams-graphs: dag-processor child failed for $dag" >&2
      cat "$TMP/$dag.err" >&2
      exit 1
    }
done
python3 - "$TMP" "$PWD/harness/ui-parity/fixtures/dags" <<'PY' > "$TMP/seed-extra.sql"
import hashlib
import json
import pathlib
import sys

tmp = pathlib.Path(sys.argv[1])
dags_dir = pathlib.Path(sys.argv[2])
dags = ["ui_parity_healthy", "ui_parity_failed", "ui_parity_states", "ui_parity_mapped"]
fixed_at = "2026-01-15 11:59:00+00"

print("begin;")
print("delete from dag_code where dag_id like 'ui_parity_%';")
print("delete from serialized_dag where dag_id like 'ui_parity_%';")
for index, dag in enumerate(dags):
    raw = (tmp / f"{dag}.out").read_text(errors="replace")
    lines = [line for line in raw.splitlines() if line.startswith("{")]
    if not lines:
        raise SystemExit(f"teams-graphs: no JSON payload for {dag}")
    parsed = json.loads(lines[-1])
    entry = parsed["dags"][0]
    if entry["dag_id"] != dag or "data" not in entry:
        raise SystemExit(f"teams-graphs: expected one {dag} payload")
    data = entry["data"]
    if dag == "ui_parity_failed":
        dependencies = data.setdefault("dag", {}).setdefault("dag_dependencies", [])
        dependencies.append({
            "source": "ui_parity_failed",
            "target": "ui_parity_mapped",
            "label": "fixture_trigger",
            "dependency_type": "trigger",
            "dependency_id": "fixture_trigger",
        })
    payload = json.dumps(data, separators=(",", ":"))
    if "$ui_parity_data$" in payload:
        raise SystemExit("teams-graphs: serialized payload contains the dollar-quote tag")
    data_hash = hashlib.sha256(payload.encode()).hexdigest()[:32]
    print(
        "insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated, "
        "dag_hash, dag_version_id) values "
        f"('10000000-0000-4000-8000-00000000000{index + 1}', '{dag}', $ui_parity_data${payload}$ui_parity_data$, "
        f"null, '{fixed_at}', '{fixed_at}', '{data_hash}', "
        f"'00000000-0000-4000-8000-00000000000{index + 1}');"
    )
    source = (dags_dir / f"{dag}.py").read_text()
    if "$ui_parity_code$" in source:
        raise SystemExit("teams-graphs: Dag source contains the dollar-quote tag")
    code_hash = hashlib.sha256(source.encode()).hexdigest()[:32]
    print(
        "insert into dag_code (id, dag_id, fileloc, created_at, last_updated, source_code, "
        "source_code_hash, language, dag_version_id) values "
        f"('30000000-0000-4000-8000-00000000000{index + 1}', '{dag}', '/opt/airflow/dags/{dag}.py', "
        f"'{fixed_at}', '{fixed_at}', $ui_parity_code${source}$ui_parity_code$, "
        f"'{code_hash}', 'python', '00000000-0000-4000-8000-00000000000{index + 1}');"
    )
print("commit;")
PY
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < "$TMP/seed-extra.sql"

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
# The grid routes' pre-existing DTO differences (a null `bundle_url` the reference's
# `response_model_exclude_none` omits, leaf `child_states`, display-name spelling) and the live
# `duration` of a running run are normalized; every Dag/run/task row and state is compared.
emit_body() {
  case "$1" in
    # 3.4.1 builds the data graph by iterating Python sets: node and edge order change between
    # processes, so compare them sorted.
    *dependency_type=data*|*dependency_type%3Ddata*)
      python3 -c 'import json, sys
def norm(value):
    if isinstance(value, dict):
        return {k: sorted(map(norm, v), key=json.dumps) if k in ("nodes", "edges") else norm(v) for k, v in value.items()}
    return value
print(json.dumps(norm(json.load(open(sys.argv[1]))), sort_keys=True))' "$TMP/body"
      ;;
    /ui/api/grid/runs/*|/ui/grid/runs/*|/ui/api/grid/ti_summaries/*|/ui/grid/ti_summaries/*)
      python3 - "$TMP/body" "$1" <<'PY'
import json
import sys

path = sys.argv[2]
text = open(sys.argv[1], "rb").read().decode()
if "/grid/runs/" in path:
    data = json.loads(text)
    out = []
    for run in data:
        out.append({
            "dag_id": run.get("dag_id"),
            "run_id": run.get("run_id"),
            "queued_at": run.get("queued_at"),
            "start_date": run.get("start_date"),
            "end_date": run.get("end_date"),
            "run_after": run.get("run_after"),
            "state": run.get("state"),
            "run_type": run.get("run_type"),
            "dag_versions": [
                {k: v.get(k) for k in ("id", "version_number", "dag_id", "bundle_name",
                                       "bundle_version", "created_at", "dag_display_name")}
                for v in run.get("dag_versions") or []
            ],
            "has_missed_deadline": run.get("has_missed_deadline"),
            "has_note": run.get("has_note"),
        })
else:
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        out.append({
            "run_id": row.get("run_id"),
            "dag_id": row.get("dag_id"),
            "task_instances": [
                {k: ti.get(k) for k in ("task_id", "state", "min_start_date", "max_end_date",
                                       "dag_version_number", "has_note", "loop_iterations_count",
                                       "latest_region_id", "latest_region_index", "retry_at")}
                for ti in row.get("task_instances") or []
            ],
        })
print(json.dumps(out, sort_keys=True))
PY
      ;;
    *)
      cat "$TMP/body"
      ;;
  esac
}
ui_call() {
  local base="$1" label="$2" token="$3" path="$4"
  local status
  status="$(curl -sS -o "$TMP/body" -w '%{http_code}' -H "Authorization: Bearer $token" "$base$path")"
  echo "### $label"
  echo "status=$status"
  if [ "$status" = 200 ]; then
    emit_body "$path"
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

REST_PATHS=(
  "/api/v2/dags/ui_parity_healthy/dagVersions"
  "/api/v2/dags/ui_parity_healthy/dagVersions?limit=1&offset=0&order_by=version_number"
  "/api/v2/dags/ui_parity_states/dagVersions"
  "/api/v2/dags/ui_parity_failed/dagVersions"
  "/api/v2/dags/ui_parity_mapped/dagVersions"
  "/api/v2/dags/~/dagVersions"
  "/api/v2/dags/~/dagVersions?limit=100&order_by=-version_number"
  "/api/v2/dags/missing/dagVersions"
  "/api/v2/dags/ui_parity_healthy/dagVersions/1"
  "/api/v2/dags/ui_parity_failed/dagVersions/1"
  "/api/v2/dags/missing/dagVersions/1"
  "/api/v2/dags/ui_parity_healthy/dagVersions/diff?base_version_number=1&target_version_number=1"
  "/api/v2/dags/ui_parity_failed/dagVersions/diff?base_version_number=1&target_version_number=1"
  "/api/v2/dags/missing/dagVersions/diff?base_version_number=1&target_version_number=1"
  "/api/v2/dagSources/ui_parity_healthy"
  "/api/v2/dagSources/ui_parity_healthy?version_number=1"
  "/api/v2/dagSources/ui_parity_states"
  "/api/v2/dagSources/ui_parity_failed"
  "/api/v2/dagSources/ui_parity_mapped"
  "/api/v2/dagSources/missing"
  "/api/v2/dagSources/~"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/dependencies"
  "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/-1/dependencies"
  "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/state_scheduled/dependencies"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/after_failure/dependencies"
  "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/dependencies"
  "/api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/taskInstances/mapped_task/1/dependencies"
  "/api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/taskInstances/mapped_task/dependencies"
  "/api/v2/dags/~/dagRuns/~/taskInstances/~/dependencies"
  "/api/v2/dags/ui_parity_healthy/dagRuns/~/taskInstances/~/dependencies"
  "/api/v2/dags/~/dagRuns/$RUN_H/taskInstances/extract/dependencies"
  "/api/v2/dags/missing/dagRuns/$RUN_H/taskInstances/extract/dependencies"
  "/api/v2/dags/missing/dagRuns/~/taskInstances/~/dependencies"
)

probe_rest() {
  local base="$1" who="$2" token="$3" path
  for path in "${REST_PATHS[@]}"; do
    call "$base" "$who" "$token" "$path"
  done
}

rest_calls() {
  local base="$1"
  probe_rest "$base" admin "$ADMIN"
  probe_rest "$base" team_a_op "$TEAM_A"
  probe_rest "$base" team_b_op "$TEAM_B"
  probe_rest "$base" viewer_a "$VIEWER_A"
  probe_rest "$base" op_none "$OP_NONE"
}

pair() { printf '%s|%s|%s\n' "$1" "$2" "$3"; }
query_pair() {
  local label="$1" ui="$2" ref="$3" query="$4"
  pair "$label" "$ui?query=$(enc "$query")" "$ref?$query"
}

ui_pairs() {
  query_pair grid-runs-healthy /ui/api/grid/runs/ui_parity_healthy /ui/grid/runs/ui_parity_healthy "order_by=-run_after"
  query_pair grid-runs-healthy-page /ui/api/grid/runs/ui_parity_healthy /ui/grid/runs/ui_parity_healthy "limit=100&order_by=-run_after"
  query_pair grid-runs-states /ui/api/grid/runs/ui_parity_states /ui/grid/runs/ui_parity_states "order_by=-run_after"
  query_pair grid-runs-failed /ui/api/grid/runs/ui_parity_failed /ui/grid/runs/ui_parity_failed "order_by=-run_after"
  query_pair grid-runs-mapped /ui/api/grid/runs/ui_parity_mapped /ui/grid/runs/ui_parity_mapped "order_by=-run_after"
  query_pair grid-runs-wildcard /ui/api/grid/runs/~ /ui/grid/runs/~ "order_by=-run_after"
  query_pair grid-runs-missing /ui/api/grid/runs/missing /ui/grid/runs/missing ""
  query_pair grid-structure-healthy /ui/api/grid/structure/ui_parity_healthy /ui/grid/structure/ui_parity_healthy ""
  query_pair grid-structure-states /ui/api/grid/structure/ui_parity_states /ui/grid/structure/ui_parity_states ""
  query_pair grid-structure-failed /ui/api/grid/structure/ui_parity_failed /ui/grid/structure/ui_parity_failed ""
  query_pair grid-structure-missing /ui/api/grid/structure/missing /ui/grid/structure/missing ""
  pair grid-ti-healthy "/ui/api/grid/ti_summaries/ui_parity_healthy?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/ui_parity_healthy?run_ids=$RUN_H"
  pair grid-ti-states "/ui/api/grid/ti_summaries/ui_parity_states?run_ids=$RUN_S" \
    "/ui/grid/ti_summaries/ui_parity_states?run_ids=$RUN_S"
  pair grid-ti-failed "/ui/api/grid/ti_summaries/ui_parity_failed?run_ids=$RUN_F" \
    "/ui/grid/ti_summaries/ui_parity_failed?run_ids=$RUN_F"
  pair grid-ti-mapped "/ui/api/grid/ti_summaries/ui_parity_mapped?run_ids=$RUN_M" \
    "/ui/grid/ti_summaries/ui_parity_mapped?run_ids=$RUN_M"
  pair grid-ti-missing-run "/ui/api/grid/ti_summaries/ui_parity_healthy?run_ids=missing" \
    "/ui/grid/ti_summaries/ui_parity_healthy?run_ids=missing"
  pair grid-ti-missing-dag "/ui/api/grid/ti_summaries/missing?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/missing?run_ids=$RUN_H"
  pair grid-ti-wildcard "/ui/api/grid/ti_summaries/~?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/~?run_ids=$RUN_H"
  pair graph-healthy "/ui/api/graph/structure/ui_parity_healthy?query=" \
    "/ui/structure/structure_data?dag_id=ui_parity_healthy"
  pair graph-healthy-root "/ui/api/graph/structure/ui_parity_healthy?query=root%3Dprepare" \
    "/ui/structure/structure_data?dag_id=ui_parity_healthy&root=prepare"
  pair graph-states "/ui/api/graph/structure/ui_parity_states?query=" \
    "/ui/structure/structure_data?dag_id=ui_parity_states"
  pair graph-failed "/ui/api/graph/structure/ui_parity_failed?query=" \
    "/ui/structure/structure_data?dag_id=ui_parity_failed"
  pair graph-mapped "/ui/api/graph/structure/ui_parity_mapped?query=" \
    "/ui/structure/structure_data?dag_id=ui_parity_mapped"
  pair graph-missing "/ui/api/graph/structure/missing?query=" \
    "/ui/structure/structure_data?dag_id=missing"
  pair graph-wildcard "/ui/api/graph/structure/~?query=" \
    "/ui/structure/structure_data?dag_id=~"
  query_pair calendar-healthy /ui/api/calendar/ui_parity_healthy /ui/calendar/ui_parity_healthy ""
  query_pair calendar-healthy-hourly /ui/api/calendar/ui_parity_healthy /ui/calendar/ui_parity_healthy "granularity=hourly"
  query_pair calendar-states /ui/api/calendar/ui_parity_states /ui/calendar/ui_parity_states "granularity=hourly"
  query_pair calendar-failed /ui/api/calendar/ui_parity_failed /ui/calendar/ui_parity_failed ""
  query_pair calendar-mapped /ui/api/calendar/ui_parity_mapped /ui/calendar/ui_parity_mapped ""
  query_pair calendar-missing /ui/api/calendar/missing /ui/calendar/missing ""
  query_pair calendar-wildcard /ui/api/calendar/~ /ui/calendar/~ ""
  query_pair code-versions-healthy /ui/api/dag_code/ui_parity_healthy/versions /api/v2/dags/ui_parity_healthy/dagVersions ""
  query_pair code-versions-states /ui/api/dag_code/ui_parity_states/versions /api/v2/dags/ui_parity_states/dagVersions ""
  query_pair code-versions-failed /ui/api/dag_code/ui_parity_failed/versions /api/v2/dags/ui_parity_failed/dagVersions ""
  query_pair code-versions-mapped /ui/api/dag_code/ui_parity_mapped/versions /api/v2/dags/ui_parity_mapped/dagVersions ""
  query_pair code-versions-wildcard /ui/api/dag_code/~/versions /api/v2/dags/~/dagVersions ""
  query_pair code-versions-wildcard-page /ui/api/dag_code/~/versions /api/v2/dags/~/dagVersions "limit=2&order_by=version_number"
  query_pair code-versions-missing /ui/api/dag_code/missing/versions /api/v2/dags/missing/dagVersions ""
  pair code-source-healthy "/ui/api/dag_code/ui_parity_healthy/source" "/api/v2/dagSources/ui_parity_healthy"
  pair code-source-healthy-v1 "/ui/api/dag_code/ui_parity_healthy/source?version_number=1" \
    "/api/v2/dagSources/ui_parity_healthy?version_number=1"
  pair code-source-failed "/ui/api/dag_code/ui_parity_failed/source?version_number=1" \
    "/api/v2/dagSources/ui_parity_failed?version_number=1"
  pair code-source-missing "/ui/api/dag_code/missing/source" "/api/v2/dagSources/missing"
  pair code-source-wildcard "/ui/api/dag_code/~/source" "/api/v2/dagSources/~"
  pair code-diff-healthy \
    "/ui/api/dag_code/ui_parity_healthy/versions/diff?query=$(enc "base_version_number=1&target_version_number=1")" \
    "/api/v2/dags/ui_parity_healthy/dagVersions/diff?base_version_number=1&target_version_number=1"
  pair code-diff-failed \
    "/ui/api/dag_code/ui_parity_failed/versions/diff?query=$(enc "base_version_number=1&target_version_number=1")" \
    "/api/v2/dags/ui_parity_failed/dagVersions/diff?base_version_number=1&target_version_number=1"
  pair code-diff-missing \
    "/ui/api/dag_code/missing/versions/diff?query=$(enc "base_version_number=1&target_version_number=1")" \
    "/api/v2/dags/missing/dagVersions/diff?base_version_number=1&target_version_number=1"
  query_pair deps-scheduling /ui/api/assets/dependencies /ui/dependencies "dependency_type=scheduling"
  query_pair deps-scheduling-node /ui/api/assets/dependencies /ui/dependencies "dependency_type=scheduling&node_id=dag%3Aui_parity_healthy"
  query_pair deps-data-raw /ui/api/assets/dependencies /ui/dependencies "dependency_type=data&node_id=asset%3A920001"
  query_pair deps-data-curated /ui/api/assets/dependencies /ui/dependencies "dependency_type=data&node_id=asset%3A920002"
  query_pair deps-data-missing /ui/api/assets/dependencies /ui/dependencies "dependency_type=data&node_id=asset%3A999999"
  query_pair deps-data-bad /ui/api/assets/dependencies /ui/dependencies "dependency_type=data&node_id=bad"
  pair ti-deps-healthy-extract \
    "/ui/api/task_instance/ui_parity_healthy/$RUN_H/extract/dependencies?map_index=-1&region=" \
    "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/-1/dependencies"
  pair ti-deps-states-scheduled \
    "/ui/api/task_instance/ui_parity_states/$RUN_S/state_scheduled/dependencies?map_index=-1&region=" \
    "/api/v2/dags/ui_parity_states/dagRuns/$RUN_S/taskInstances/state_scheduled/-1/dependencies"
  pair ti-deps-failed-after \
    "/ui/api/task_instance/ui_parity_failed/$RUN_F/after_failure/dependencies?map_index=-1&region=" \
    "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/after_failure/-1/dependencies"
  pair ti-deps-failed-failing \
    "/ui/api/task_instance/ui_parity_failed/$RUN_F/failing_task/dependencies?map_index=-1&region=" \
    "/api/v2/dags/ui_parity_failed/dagRuns/$RUN_F/taskInstances/failing_task/-1/dependencies"
  pair ti-deps-mapped-1 \
    "/ui/api/task_instance/ui_parity_mapped/$RUN_M/mapped_task/dependencies?map_index=1&region=" \
    "/api/v2/dags/ui_parity_mapped/dagRuns/$RUN_M/taskInstances/mapped_task/1/dependencies"
  pair ti-deps-missing-task \
    "/ui/api/task_instance/ui_parity_healthy/$RUN_H/missing/dependencies?map_index=-1&region=" \
    "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/missing/-1/dependencies"
  pair ti-deps-missing-dag \
    "/ui/api/task_instance/missing/$RUN_H/extract/dependencies?map_index=-1&region=" \
    "/api/v2/dags/missing/dagRuns/$RUN_H/taskInstances/extract/-1/dependencies"
  pair ti-deps-wildcard \
    "/ui/api/task_instance/~/~/~/dependencies?map_index=-1&region=" \
    "/api/v2/dags/~/dagRuns/~/taskInstances/~/-1/dependencies"
}

ui_custom_pairs() {
  pair grid-summaries-healthy "/ui/api/detail/grid_summaries/ui_parity_healthy?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/ui_parity_healthy?run_ids=$RUN_H"
  pair grid-summaries-failed "/ui/api/detail/grid_summaries/ui_parity_failed?run_ids=$RUN_F" \
    "/ui/grid/ti_summaries/ui_parity_failed?run_ids=$RUN_F"
  pair grid-summaries-states "/ui/api/detail/grid_summaries/ui_parity_states?run_ids=$RUN_S" \
    "/ui/grid/ti_summaries/ui_parity_states?run_ids=$RUN_S"
  pair grid-summaries-missing-run "/ui/api/detail/grid_summaries/ui_parity_healthy?run_ids=missing" \
    "/ui/grid/ti_summaries/ui_parity_healthy?run_ids=missing"
  pair grid-summaries-missing-dag "/ui/api/detail/grid_summaries/missing?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/missing?run_ids=$RUN_H"
  pair grid-summaries-wildcard "/ui/api/detail/grid_summaries/~?run_ids=$RUN_H" \
    "/ui/grid/ti_summaries/~?run_ids=$RUN_H"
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
echo "teams-graphs REST: $(grep -c '^###' "$TMP/rest-ref") answers identical"

ui_roles_base "$REF" body > "$TMP/ui-ref"
ui_roles_base "$RUST" body > "$TMP/ui-rust"
diff "$TMP/ui-ref" "$TMP/ui-rust"
echo "teams-graphs UI: $(grep -c '^###' "$TMP/ui-ref") answers match 3.4.1"

ui_custom_base "$REF" > "$TMP/ui-custom-ref"
ui_custom_base "$RUST" > "$TMP/ui-custom-rust"
diff "$TMP/ui-custom-ref" "$TMP/ui-custom-rust"
echo "teams-graphs UI custom DTO statuses: $(grep -c '^###' "$TMP/ui-custom-ref") match 3.4.1"

if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware graph reads to the original:" >&2
  cat "$TMP/fallback" >&2
  exit 1
fi
echo "teams-graphs Simple: 0 fallbacks"

# FAB has no teams: its answers must stay unchanged for the same REST reads.
stop_front
docker rm -f "$NET-api" >/dev/null 2>&1 || true
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  -e AIRFLOW__API__SECRET_KEY=teams-graphs-harness \
  -e AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  -e AIRFLOW__API_AUTH__JWT_SECRET=teams-graphs-harness-secret-teams-graphs-harness-secret-br \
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
  AIRFLOW__API__SECRET_KEY=teams-graphs-harness \
  AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  AIRFLOW__API_AUTH__JWT_SECRET=teams-graphs-harness-secret-teams-graphs-harness-secret-br \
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
if [ -s "$TMP/fallback-fab" ]; then
  echo "the FAB front door proxied native graph reads to the original:" >&2
  cat "$TMP/fallback-fab" >&2
  exit 1
fi
echo "teams-graphs FAB: $(grep -c '^###' "$TMP/ref-fab") answers unchanged"
