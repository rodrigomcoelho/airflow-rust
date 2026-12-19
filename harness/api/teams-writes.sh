#!/usr/bin/env bash
# Multi-team writes: Dag patch/favorite, Dag Run trigger/patch/delete/clear, Task Instance
# patch/state-store/clear, Dag Run clear/partitions, parseDagFile and backfill writes must match
# Airflow 3.4.1 byte for byte for SimpleAuthManager callers in two teams, a Viewer and a team-less
# Op, answered natively by the front door, with the same database rows and audit `log` rows.
# FAB and non-multi-team parity stay covered by the existing harness suite.
#
# A/B against two seeded metadata databases: the reference api-server answers one; the Rust front
# door (against the other) proxies its own original to the reference, which is only allowed for
# auth/health and would be recorded in the fallback log.
#
# Starts its own PostgreSQL and reference api-server, then the Rust front door. Needs
# `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-writes
PG_PORT="${TEAMS_WRITES_PG_PORT:-19010}"
REF_PORT="${TEAMS_WRITES_REF_PORT:-19008}"
RUST_PORT="${TEAMS_WRITES_RUST_PORT:-19009}"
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
  docker logs --tail 40 "$NET-api" >&2 || true
  cat "$TMP/front.log" >&2 || true
  exit 1
}

PASSWORDS='{"root":"rootpw","team_a_op":"apw","team_b_op":"bpw","viewer_a":"vpw","op_none":"npw"}'
USERS='root:admin,team_a_op:op:team_a,team_b_op:op:team_b,viewer_a:viewer:team_a,op_none:op'
BUNDLES='[{"name":"ui_parity","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_a"},{"name":"ui_parity_team_b","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_b"}]'
echo "$PASSWORDS" > "$TMP/passwords.json"

cat > "$TMP/normalize.py" <<'PY'
import json, re, sys

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)
NORMALIZED_UUID = "<uuid>"


def norm_string(value):
    value = UUID.sub(NORMALIZED_UUID, value)
    value = re.sub(
        r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?",
        "<t>",
        value,
    )
    value = re.sub(r'"traceparent"\s*:\s*"[^"]*"', '"traceparent":"<trace>"', value)
    value = re.sub(r'"unixname"\s*:\s*"[^"]*"', '"unixname":"<user>"', value)
    return value


def walk(value):
    if isinstance(value, str):
        return norm_string(value)
    if isinstance(value, list):
        return [walk(item) for item in value]
    if isinstance(value, dict):
        return {key: walk(item) for key, item in value.items()}
    return value


text = sys.stdin.read()
if "--text" in sys.argv:
    sys.stdout.write(norm_string(text))
else:
    stripped = text.strip()
    if not stripped:
        sys.exit(0)
    try:
        value = json.loads(stripped)
    except json.JSONDecodeError:
        print(norm_string(stripped))
    else:
        printed = json.dumps(walk(value), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        print(norm_string(printed))
PY

settle=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
  "AIRFLOW__CORE__MULTI_TEAM=True"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__API__SECRET_KEY=teams-writes-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-writes-harness-secret-teams-writes-harness-secret-wr"
  "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLES"
)
env_args=()
for entry in "${settle[@]}"; do env_args+=(-e "$entry"); done

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=postgres postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done
docker exec "$NET-pg" psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c 'create database airflow_ref' -c 'create database airflow_rust' >/dev/null

docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow_ref" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  -v "$PWD/harness/ui-parity/fixtures/dags:/opt/airflow/dags:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"
docker exec "$NET-api" bash -c \
  "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg2://airflow:airflow@$NET-pg/airflow_rust' airflow db migrate" >/dev/null

DAGS=(ui_parity_healthy ui_parity_failed ui_parity_states ui_parity_mapped)
for dag in "${DAGS[@]}"; do
  docker exec "$NET-api" python3 /opt/airflow/scripts/dagproc_child.py \
    --file "/opt/airflow/dags/$dag.py" \
    --bundle-path /opt/airflow/dags \
    --bundle-name ui_parity > "$TMP/$dag.out" 2> "$TMP/$dag.err" || {
      echo "teams-writes: dag-processor child failed for $dag" >&2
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
        raise SystemExit(f"teams-writes: no JSON payload for {dag}")
    parsed = json.loads(lines[-1])
    entry = parsed["dags"][0]
    if entry["dag_id"] != dag or "data" not in entry:
        raise SystemExit(f"teams-writes: expected one {dag} payload")
    payload = json.dumps(entry["data"], separators=(",", ":"))
    if "$ui_parity_data$" in payload:
        raise SystemExit("teams-writes: serialized payload contains the dollar-quote tag")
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
        raise SystemExit("teams-writes: Dag source contains the dollar-quote tag")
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

seed_db() {
  local db="$1"
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null \
    < harness/ui-parity/fixtures/seed.sql
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null \
    < harness/ui-parity/fixtures/teams.sql
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
begin;
-- Make ui_parity_states a team-less Dag so every call also covers a global row.
insert into dag_bundle (name, active, version, last_refreshed, signed_url_template, template_params)
values ('ui_parity_teamless', true, 'fixture-1', '2026-01-15 11:59:00+00', null, null)
on conflict do nothing;
update dag set bundle_name = 'ui_parity_teamless' where dag_id = 'ui_parity_states';
update dag_version set bundle_name = 'ui_parity_teamless' where dag_id = 'ui_parity_states';
commit;
SQL
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null \
    < "$TMP/seed-extra.sql"
}
seed_db airflow_ref
seed_db airflow_rust

stop_front
env "${settle[@]}" PORT="$RUST_PORT" \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow_rust" \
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

ADMIN="$(login root rootpw)"
TEAM_A="$(login team_a_op apw)"
TEAM_B="$(login team_b_op bpw)"
VIEWER_A="$(login viewer_a vpw)"
OP_NONE="$(login op_none npw)"

RUN_H='scheduled__2026-01-15T06%3A00%3A00%2B00%3A00'
RUN_F='scheduled__2026-01-15T05%3A00%3A00%2B00%3A00'
RUN_S='scheduled__2026-01-15T11%3A00%3A00%2B00%3A00'
RUN_M='scheduled__2026-01-15T07%3A00%3A00%2B00%3A00'

psql_db() {
  docker exec -i "$NET-pg" psql -U airflow -d "$1" -X -q -A -t -v ON_ERROR_STOP=1 -c "$2" < /dev/null
}
call() {
  local base="$1" who="$2" token="$3" label="$4" method="$5" path="$6" body="${7-}"
  printf '### %s %s %s %s\n' "$who" "$label" "$method" "$path"
  local code
  if [ "$#" -ge 7 ]; then
    code="$(curl -sS -o "$TMP/body" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" "$base$path")"
  else
    code="$(curl -sS -o "$TMP/body" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $token" "$base$path")"
  fi
  echo "status=$code"
  python3 "$TMP/normalize.py" < "$TMP/body"
  echo
}

dump_db() {
  local db="$1"
  printf '## dag\n'
  psql_db "$db" "select dag_id || '|' || is_paused || '|' || is_draining from dag order by dag_id" |
    python3 "$TMP/normalize.py" --text
  printf '## favorites\n'
  psql_db "$db" "select user_id || '|' || dag_id from dag_favorite order by user_id, dag_id" |
    python3 "$TMP/normalize.py" --text
  printf '## dag_runs\n'
  psql_db "$db" "select dag_id || '|' || run_id || '|' || coalesce(state, '-') || '|' ||
                        coalesce(run_type, '-') || '|' || coalesce(triggered_by, '-') || '|' ||
                        coalesce(triggering_user_name, '-') || '|' || coalesce(conf::text, '-') || '|' ||
                        coalesce(partition_key, '-') || '|' || clear_number || '|' ||
                        coalesce(logical_date::text, '-') || '|' ||
                        coalesce(data_interval_start::text, '-') || '|' ||
                        coalesce(data_interval_end::text, '-') || '|' ||
                        coalesce(run_after::text, '-') || '|' ||
                        coalesce(backfill_id::text, '-')
                   from dag_run order by dag_id, run_id" |
    python3 "$TMP/normalize.py" --text
  printf '## dag_run_notes\n'
  psql_db "$db" "select dr.dag_id || '|' || dr.run_id || '|' || n.user_id || '|' || n.content
                   from dag_run_note n join dag_run dr on dr.id = n.dag_run_id
                  order by dr.dag_id, dr.run_id" |
    python3 "$TMP/normalize.py" --text
  printf '## task_instances\n'
  psql_db "$db" "select ti.dag_id || '|' || ti.run_id || '|' || ti.task_id || '|' ||
                        ti.region_index || '|' || coalesce(ti.rendered_map_index, '-') || '|' ||
                        coalesce(ti.state, '-') || '|' || ti.try_number || '|' || ti.working_set || '|' ||
                        coalesce(ti.start_date::text, '-') || '|' || coalesce(ti.end_date::text, '-') || '|' ||
                        coalesce(ti.next_method, '-') || '|' || coalesce(ti.next_kwargs::text, '-')
                   from task_instance ti
                  order by ti.dag_id, ti.run_id, ti.task_id, ti.region_index, ti.try_number, ti.working_set" |
    python3 "$TMP/normalize.py" --text
  printf '## task_instance_notes\n'
  psql_db "$db" "select ti.dag_id || '|' || ti.run_id || '|' || ti.task_id || '|' ||
                        ti.region_index || '|' || n.user_id || '|' || n.content
                   from task_instance_note n join task_instance ti on ti.id = n.ti_id
                  order by ti.dag_id, ti.run_id, ti.task_id, ti.region_index" |
    python3 "$TMP/normalize.py" --text
  printf '## task_state_store\n'
  psql_db "$db" "select dag_id || '|' || run_id || '|' || task_id || '|' || region_index || '|' ||
                        key || '|' || value || '|' || coalesce(expires_at::text, '-')
                   from task_state_store order by dag_id, run_id, task_id, region_index, key" |
    python3 "$TMP/normalize.py" --text
  printf '## backfills\n'
  psql_db "$db" "select id || '|' || dag_id || '|' || from_date::text || '|' || to_date::text || '|' ||
                        coalesce(dag_run_conf::text, '-') || '|' || is_paused || '|' || reprocess_behavior || '|' ||
                        max_active_runs || '|' || coalesce(triggering_user_name, '-') || '|' ||
                        (completed_at is not null)::text
                   from backfill order by id" |
    python3 "$TMP/normalize.py" --text
  printf '## backfill_dag_runs\n'
  psql_db "$db" "select b.dag_id || '|' || b.id || '|' || coalesce(dr.run_id, '-') || '|' ||
                        coalesce(bdr.exception_reason, '-') || '|' || coalesce(bdr.logical_date::text, '-') || '|' ||
                        bdr.sort_ordinal
                   from backfill_dag_run bdr join backfill b on b.id = bdr.backfill_id
                   left join dag_run dr on dr.id = bdr.dag_run_id
                  order by b.id, bdr.sort_ordinal" |
    python3 "$TMP/normalize.py" --text
  printf '## parsing_requests\n'
  psql_db "$db" "select id || '|' || coalesce(bundle_name, '-') || '|' || relative_fileloc
                   from dag_priority_parsing_request order by id" |
    python3 "$TMP/normalize.py" --text
  printf '## log\n'
  psql_db "$db" "select l.id || '|' || l.event || '|' || coalesce(l.dag_id, '-') || '|' ||
                        coalesce(l.task_id, '-') || '|' || coalesce(l.map_index::text, '-') || '|' ||
                        coalesce(l.run_id, '-') || '|' || coalesce(l.owner, '-') || '|' ||
                        coalesce(l.owner_display_name, '-') || '|' || coalesce(l.team_name, '-') || '|' ||
                        coalesce(l.try_number::text, '-') || '|' ||
                        coalesce(ti.dag_id || '/' || ti.run_id || '/' || ti.task_id || '/' || ti.region_index, '-') || '|' ||
                        l.extra
                   from log l left join task_instance ti on ti.id = l.task_instance_id
                  where l.id >= 960001 order by l.id" |
    python3 "$TMP/normalize.py" --text
}

token_for() {
  docker exec "$NET-api" python3 -c \
    'import sys; from itsdangerous import URLSafeSerializer; print(URLSafeSerializer("teams-writes-harness").dumps({"bundle_name": sys.argv[1], "relative_fileloc": sys.argv[2]}))' \
    "$1" "$2"
}
PARSE_TOKEN="$(token_for ui_parity ui_parity_healthy.py)"
PARSE_TOKEN_B="$(token_for ui_parity_team_b ui_parity_failed.py)"
PARSE_TOKEN_S="$(token_for ui_parity_teamless ui_parity_states.py)"
NO_DAG_TOKEN="$(token_for ui_parity no_such_file.py)"

run_sequence() {
  local base="$1" db="$2"
  local H=/api/v2/dags/ui_parity_healthy F=/api/v2/dags/ui_parity_failed
  local S=/api/v2/dags/ui_parity_states M=/api/v2/dags/ui_parity_mapped

  # Favorites.
  call "$base" team_a_op "$TEAM_A" favorite-own POST "$H/favorite"
  call "$base" team_b_op "$TEAM_B" favorite-other POST "$H/favorite"
  call "$base" viewer_a "$VIEWER_A" favorite-viewer POST "$H/favorite"
  call "$base" op_none "$OP_NONE" favorite-teamless POST "$S/favorite"
  call "$base" op_none "$OP_NONE" favorite-global-dag POST "$H/favorite"
  call "$base" team_a_op "$TEAM_A" favorite-again POST "$H/favorite"
  call "$base" team_a_op "$TEAM_A" unfavorite-own POST "$H/unfavorite"
  call "$base" team_a_op "$TEAM_A" unfavorite-again POST "$H/unfavorite"
  call "$base" team_a_op "$TEAM_A" favorite-missing POST "/api/v2/dags/missing/favorite"
  call "$base" team_a_op "$TEAM_A" favorite-wildcard POST "/api/v2/dags/~/favorite"
  call "$base" admin "$ADMIN" favorite-failed POST "$F/favorite"
  call "$base" team_b_op "$TEAM_B" unfavorite-failed POST "$F/unfavorite"
  call "$base" team_b_op "$TEAM_B" unfavorite-missing POST "/api/v2/dags/missing/unfavorite"

  # Patch Dag: pause, resume, masks, refusals, missing and wildcard.
  call "$base" team_a_op "$TEAM_A" patch-pause PATCH "$H" '{"is_paused":true}'
  call "$base" team_b_op "$TEAM_B" patch-other PATCH "$H" '{"is_paused":false}'
  call "$base" viewer_a "$VIEWER_A" patch-viewer PATCH "$H" '{"is_paused":false}'
  call "$base" team_a_op "$TEAM_A" patch-invalid PATCH "$H" '{"is_paused":"maybe"}'
  call "$base" viewer_a "$VIEWER_A" patch-invalid-viewer PATCH "$H" '{"is_paused":"maybe"}'
  call "$base" team_b_op "$TEAM_B" patch-resume PATCH "$F" '{"is_paused":true}'
  call "$base" team_b_op "$TEAM_B" patch-mask PATCH "$F?update_mask=is_paused" '{"is_paused":false}'
  call "$base" op_none "$OP_NONE" patch-teamless PATCH "$S" '{"is_paused":false}'
  call "$base" admin "$ADMIN" patch-draining PATCH "$M" '{"scheduling_state":"draining"}'
  call "$base" admin "$ADMIN" patch-active PATCH "$M" '{"scheduling_state":"active"}'
  call "$base" team_a_op "$TEAM_A" patch-missing PATCH "/api/v2/dags/missing" '{"is_paused":true}'
  call "$base" team_a_op "$TEAM_A" patch-wildcard PATCH "/api/v2/dags/~" '{"is_paused":true}'

  # Trigger Dag Runs.
  call "$base" team_a_op "$TEAM_A" trigger-a POST "$H/dagRuns" '{"dag_run_id":"tw_a","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" team_b_op "$TEAM_B" trigger-other POST "$H/dagRuns" '{"dag_run_id":"tw_no","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" viewer_a "$VIEWER_A" trigger-viewer POST "$H/dagRuns" '{"dag_run_id":"tw_no2","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" op_none "$OP_NONE" trigger-global-dag POST "$H/dagRuns" '{"dag_run_id":"tw_no3","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-missing POST "/api/v2/dags/missing/dagRuns" '{"dag_run_id":"tw_missing","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-wildcard POST "/api/v2/dags/~/dagRuns" '{"dag_run_id":"tw_wild","logical_date":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-drain-missing POST "/api/v2/dags/missing/dagRuns" '{"dag_run_id":"tw_drain","logical_date":"2026-01-17T06:00:00Z","drain_dag":true}'
  call "$base" team_b_op "$TEAM_B" trigger-b POST "$F/dagRuns" '{"dag_run_id":"tw_b","logical_date":"2026-01-17T05:00:00Z"}'
  call "$base" op_none "$OP_NONE" trigger-teamless POST "$S/dagRuns" '{"dag_run_id":"tw_states","logical_date":"2026-01-17T12:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-clear POST "$H/dagRuns" '{"dag_run_id":"tw_clear","logical_date":"2026-01-18T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-bulk POST "$H/dagRuns" '{"dag_run_id":"tw_bulk","logical_date":"2026-01-19T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-bulk2 POST "$H/dagRuns" '{"dag_run_id":"tw_bulk2","logical_date":"2026-01-20T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-clearrun POST "$H/dagRuns" '{"dag_run_id":"tw_clearrun","logical_date":"2026-01-21T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" trigger-del POST "$H/dagRuns" '{"dag_run_id":"tw_del","logical_date":"2026-01-22T06:00:00Z"}'
  call "$base" admin "$ADMIN" trigger-admin POST "$H/dagRuns" '{"dag_run_id":"tw_admin","logical_date":"2026-01-23T06:00:00Z"}'

  # Patch Dag Runs.
  call "$base" team_a_op "$TEAM_A" patch-run-note PATCH "$H/dagRuns/tw_a" '{"note":"run note"}'
  call "$base" team_b_op "$TEAM_B" patch-run-other PATCH "$H/dagRuns/tw_a" '{"note":"nope"}'
  call "$base" viewer_a "$VIEWER_A" patch-run-viewer PATCH "$H/dagRuns/tw_a" '{"note":"nope"}'
  call "$base" team_a_op "$TEAM_A" patch-run-state PATCH "$H/dagRuns/tw_a" '{"state":"failed"}'
  call "$base" team_a_op "$TEAM_A" patch-run-clear-note PATCH "$H/dagRuns/tw_a" '{"note":""}'
  call "$base" team_a_op "$TEAM_A" patch-run-missing PATCH "$H/dagRuns/nope" '{"note":"x"}'
  call "$base" team_a_op "$TEAM_A" patch-run-missing-dag PATCH "/api/v2/dags/missing/dagRuns/nope" '{"note":"x"}'
  call "$base" team_a_op "$TEAM_A" patch-run-wildcard PATCH "/api/v2/dags/~/dagRuns/~" '{"note":"x"}'
  call "$base" team_b_op "$TEAM_B" patch-run-b PATCH "$F/dagRuns/tw_b" '{"note":"failed note"}'

  # Task Instance patch (note/state) and dry-run, mapped route and mapped index.
  call "$base" team_a_op "$TEAM_A" ti-note PATCH "$H/dagRuns/tw_a/taskInstances/extract" '{"note":"ti note"}'
  call "$base" team_a_op "$TEAM_A" ti-state PATCH "$H/dagRuns/tw_a/taskInstances/transform_a" '{"new_state":"failed"}'
  call "$base" team_b_op "$TEAM_B" ti-other PATCH "$H/dagRuns/tw_a/taskInstances/extract" '{"note":"nope"}'
  call "$base" viewer_a "$VIEWER_A" ti-viewer PATCH "$H/dagRuns/tw_a/taskInstances/extract" '{"note":"nope"}'
  call "$base" team_a_op "$TEAM_A" ti-missing PATCH "$H/dagRuns/tw_a/taskInstances/missing" '{"note":"x"}'
  call "$base" team_a_op "$TEAM_A" ti-missing-dag PATCH "/api/v2/dags/missing/dagRuns/tw_a/taskInstances/extract" '{"note":"x"}'
  call "$base" team_a_op "$TEAM_A" ti-mask PATCH "$H/dagRuns/tw_a/taskInstances/transform_b?update_mask=note" '{"note":"masked","new_state":"failed"}'
  call "$base" team_b_op "$TEAM_B" ti-mapped-note PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/1" '{"note":"mapped note"}'
  call "$base" team_a_op "$TEAM_A" ti-mapped-other PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/1" '{"note":"nope"}'
  call "$base" viewer_a "$VIEWER_A" ti-mapped-viewer PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/1" '{"note":"nope"}'
  call "$base" team_b_op "$TEAM_B" ti-mapped-missing PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/7" '{"note":"x"}'
  call "$base" team_a_op "$TEAM_A" ti-dry-run PATCH "$H/dagRuns/tw_a/taskInstances/extract/dry_run" '{"new_state":"success"}'
  call "$base" team_b_op "$TEAM_B" ti-dry-run-other PATCH "$H/dagRuns/tw_a/taskInstances/extract/dry_run" '{"new_state":"success"}'
  call "$base" team_b_op "$TEAM_B" ti-mapped-dry PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/1/dry_run" '{"note":"dry"}'
  call "$base" team_a_op "$TEAM_A" ti-mapped-dry-other PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task/1/dry_run" '{"note":"dry"}'

  # Task groups.
  call "$base" op_none "$OP_NONE" group-note PATCH "$S/dagRuns/$RUN_S/taskGroupInstances/group_a" '{"note":"group note"}'
  call "$base" viewer_a "$VIEWER_A" group-viewer PATCH "$S/dagRuns/$RUN_S/taskGroupInstances/group_a" '{"note":"nope"}'
  call "$base" team_b_op "$TEAM_B" group-other PATCH "$H/dagRuns/tw_a/taskGroupInstances/group_a" '{"note":"nope"}'
  call "$base" op_none "$OP_NONE" group-dry PATCH "$S/dagRuns/$RUN_S/taskGroupInstances/group_a/dry_run" '{"new_state":"failed"}'
  call "$base" viewer_a "$VIEWER_A" group-dry-viewer PATCH "$S/dagRuns/$RUN_S/taskGroupInstances/group_a/dry_run" '{"new_state":"failed"}'

  # Task state store writes on the seeded healthy run.
  local STORE="/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/extract/state-store"
  call "$base" team_a_op "$TEAM_A" store-put PUT "$STORE/tw_key" '{"value":{"a":1},"expires_at":"2026-12-01T00:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" store-patch PATCH "$STORE/tw_key" '{"value":"two"}'
  call "$base" team_b_op "$TEAM_B" store-delete-other DELETE "$STORE/tw_key"
  call "$base" viewer_a "$VIEWER_A" store-put-viewer PUT "$STORE/tw_key" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" store-put-null PUT "$STORE/tw_null" '{"value":1,"expires_at":null}'
  call "$base" team_a_op "$TEAM_A" store-delete DELETE "$STORE/tw_key"
  call "$base" team_a_op "$TEAM_A" store-delete-missing DELETE "$STORE/tw_key"
  call "$base" team_a_op "$TEAM_A" store-missing-task PUT "/api/v2/dags/ui_parity_healthy/dagRuns/$RUN_H/taskInstances/nope/state-store/k" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" store-missing-dag PUT "/api/v2/dags/missing/dagRuns/$RUN_H/taskInstances/extract/state-store/k" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" store-clear DELETE "$STORE?all_map_indices=TRUE"

  # Clear Task Instances.
  call "$base" team_a_op "$TEAM_A" clear-tis-dry POST "$H/clearTaskInstances" '{"dag_run_id":"tw_clear","task_ids":["extract"],"dry_run":true}'
  call "$base" team_b_op "$TEAM_B" clear-tis-other POST "$H/clearTaskInstances" '{"dag_run_id":"tw_clear","task_ids":["extract"],"dry_run":false}'
  call "$base" viewer_a "$VIEWER_A" clear-tis-viewer POST "$H/clearTaskInstances" '{"dag_run_id":"tw_clear","task_ids":["extract"],"dry_run":false}'
  call "$base" viewer_a "$VIEWER_A" clear-tis-viewer-dry POST "$H/clearTaskInstances" '{"dag_run_id":"tw_clear","task_ids":["extract"],"dry_run":true}'
  call "$base" team_a_op "$TEAM_A" clear-tis-real POST "$H/clearTaskInstances" '{"dag_run_id":"tw_clear","task_ids":["extract","transform_a"],"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-tis-missing POST "/api/v2/dags/missing/clearTaskInstances" '{"task_ids":["extract"],"dry_run":false}'
  call "$base" op_none "$OP_NONE" clear-tis-teamless POST "$S/clearTaskInstances" '{"dag_run_id":"tw_states","task_ids":["state_scheduled"],"dry_run":false}'

  # Clear one Dag Run.
  call "$base" team_a_op "$TEAM_A" clear-run-real POST "$H/dagRuns/tw_clearrun/clear" '{"dry_run":false,"note":"cleared"}'
  call "$base" team_b_op "$TEAM_B" clear-run-other POST "$H/dagRuns/tw_clearrun/clear" '{"dry_run":false}'
  call "$base" viewer_a "$VIEWER_A" clear-run-viewer POST "$H/dagRuns/tw_clearrun/clear" '{"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-run-missing POST "$H/dagRuns/nope/clear" '{"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-run-missing-dag POST "/api/v2/dags/missing/dagRuns/nope/clear" '{"dry_run":false}'

  # Clear partitions.
  call "$base" team_a_op "$TEAM_A" partitions-dry POST "$H/clearPartitions" '{"run_id":"tw_clearrun","dry_run":true}'
  call "$base" team_b_op "$TEAM_B" partitions-other POST "$H/clearPartitions" '{"run_id":"tw_clearrun","dry_run":false}'
  call "$base" team_a_op "$TEAM_A" partitions-real POST "$H/clearPartitions" '{"run_id":"tw_clearrun","dry_run":false}'
  call "$base" team_a_op "$TEAM_A" partitions-missing POST "$H/clearPartitions" '{"run_id":"nope","dry_run":false}'
  call "$base" team_a_op "$TEAM_A" partitions-missing-dag POST "/api/v2/dags/missing/clearPartitions" '{"run_id":"x","dry_run":false}'

  # Clear Dag Runs in bulk.
  call "$base" team_a_op "$TEAM_A" clear-dagruns-own POST "$H/clearDagRuns" '{"dag_runs":[{"dag_run_id":"tw_bulk"}],"dry_run":false}'
  call "$base" team_b_op "$TEAM_B" clear-dagruns-other POST "$H/clearDagRuns" '{"dag_runs":[{"dag_run_id":"tw_bulk2"}],"dry_run":false}'
  call "$base" viewer_a "$VIEWER_A" clear-dagruns-viewer POST "$H/clearDagRuns" '{"dag_runs":[{"dag_run_id":"tw_bulk2"}],"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-dagruns-wild POST "/api/v2/dags/~/clearDagRuns" '{"dag_runs":[{"dag_id":"ui_parity_healthy","dag_run_id":"tw_bulk2"}],"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-dagruns-wild-other POST "/api/v2/dags/~/clearDagRuns" '{"dag_runs":[{"dag_id":"ui_parity_failed","dag_run_id":"tw_b"}],"dry_run":false}'
  call "$base" team_a_op "$TEAM_A" clear-dagruns-wild-missing POST "/api/v2/dags/~/clearDagRuns" '{"dag_runs":[{"dag_id":"missing","dag_run_id":"x"}],"dry_run":false}'

  # Delete Dag Run.
  call "$base" team_b_op "$TEAM_B" delete-run-other DELETE "$H/dagRuns/tw_del"
  call "$base" viewer_a "$VIEWER_A" delete-run-viewer DELETE "$H/dagRuns/tw_del"
  call "$base" team_a_op "$TEAM_A" delete-run-own DELETE "$H/dagRuns/tw_del"
  call "$base" team_a_op "$TEAM_A" delete-run-missing DELETE "$H/dagRuns/nope"
  call "$base" op_none "$OP_NONE" delete-run-running DELETE "$S/dagRuns/$RUN_S"

  # Backfills: dry-run, create, lifecycle.
  call "$base" team_a_op "$TEAM_A" backfill-dry POST /api/v2/backfills/dry_run '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" team_b_op "$TEAM_B" backfill-dry-other POST /api/v2/backfills/dry_run '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" backfill-dry-missing POST /api/v2/backfills/dry_run '{"dag_id":"missing","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" backfill-create POST /api/v2/backfills '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" team_b_op "$TEAM_B" backfill-create-other POST /api/v2/backfills '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" viewer_a "$VIEWER_A" backfill-create-viewer POST /api/v2/backfills '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" backfill-create-missing POST /api/v2/backfills '{"dag_id":"missing","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}'
  call "$base" op_none "$OP_NONE" backfill-create-teamless POST /api/v2/backfills '{"dag_id":"ui_parity_states","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-10T02:00:00Z"}'
  call "$base" team_b_op "$TEAM_B" backfill-pause-other PUT /api/v2/backfills/980003/pause
  call "$base" viewer_a "$VIEWER_A" backfill-pause-viewer PUT /api/v2/backfills/980003/pause
  call "$base" team_a_op "$TEAM_A" backfill-pause PUT /api/v2/backfills/980003/pause
  call "$base" team_a_op "$TEAM_A" backfill-unpause PUT /api/v2/backfills/980003/unpause
  call "$base" team_a_op "$TEAM_A" backfill-cancel PUT /api/v2/backfills/980003/cancel
  call "$base" team_a_op "$TEAM_A" backfill-cancel-again PUT /api/v2/backfills/980003/cancel
  call "$base" team_a_op "$TEAM_A" backfill-pause-done PUT /api/v2/backfills/980003/pause
  call "$base" op_none "$OP_NONE" backfill-pause-teamless PUT /api/v2/backfills/980004/pause
  call "$base" op_none "$OP_NONE" backfill-unpause-teamless PUT /api/v2/backfills/980004/unpause
  call "$base" op_none "$OP_NONE" backfill-cancel-teamless PUT /api/v2/backfills/980004/cancel
  call "$base" team_a_op "$TEAM_A" backfill-pause-missing PUT /api/v2/backfills/999999/pause
  call "$base" team_a_op "$TEAM_A" backfill-pause-invalid PUT /api/v2/backfills/-1/pause
  call "$base" team_a_op "$TEAM_A" backfill-pause-nan PUT /api/v2/backfills/nope/pause

  # Parse Dag file.
  call "$base" team_a_op "$TEAM_A" parse-own PUT "/api/v2/parseDagFile/$PARSE_TOKEN"
  call "$base" team_a_op "$TEAM_A" parse-other PUT "/api/v2/parseDagFile/$PARSE_TOKEN_B"
  call "$base" team_b_op "$TEAM_B" parse-own-b PUT "/api/v2/parseDagFile/$PARSE_TOKEN_B"
  call "$base" team_b_op "$TEAM_B" parse-other-b PUT "/api/v2/parseDagFile/$PARSE_TOKEN"
  call "$base" viewer_a "$VIEWER_A" parse-viewer PUT "/api/v2/parseDagFile/$PARSE_TOKEN"
  call "$base" admin "$ADMIN" parse-admin PUT "/api/v2/parseDagFile/$PARSE_TOKEN_S"
  call "$base" team_a_op "$TEAM_A" parse-bad PUT "/api/v2/parseDagFile/abc.def"
  call "$base" team_a_op "$TEAM_A" parse-no-dag PUT "/api/v2/parseDagFile/$NO_DAG_TOKEN"
  call "$base" admin "$ADMIN" parse-no-dag-admin PUT "/api/v2/parseDagFile/$NO_DAG_TOKEN"

  dump_db "$db"
}

: > "$TMP/fallback"
run_sequence "$REF" airflow_ref > "$TMP/ref.out"
run_sequence "$RUST" airflow_rust > "$TMP/rust.out"
if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware writes to the original:" >&2
  cat "$TMP/fallback" >&2
  exit 1
fi
diff -u "$TMP/ref.out" "$TMP/rust.out"
echo "teams-writes: $(grep -c '^###' "$TMP/ref.out") calls match 3.4.1, 0 fallbacks"
