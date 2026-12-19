#!/usr/bin/env bash
# Multi-team admin/asset/XCom/HITL writes: pools, variables, connections, asset materialize and
# state-store, queued-event deletes, XCom writes and HITL responses must match Airflow 3.4.1 byte
# for byte for SimpleAuthManager callers in two teams, a Viewer and a team-less Op, answered
# natively by the front door, with the same database rows and audit `log` rows. FAB and
# non-multi-team parity stay covered by the existing harness suite.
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

NET=airflow-teams-writes-admin
PG_PORT="${TEAMS_WRITES_ADMIN_PG_PORT:-19020}"
REF_PORT="${TEAMS_WRITES_ADMIN_REF_PORT:-19018}"
RUST_PORT="${TEAMS_WRITES_ADMIN_RUST_PORT:-19019}"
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
    value = re.sub(r'"timestamp"\s*:\s*[0-9]+(?:\.[0-9]+)?', '"timestamp":<t>', value)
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
  "AIRFLOW__API__SECRET_KEY=teams-writes-admin-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-writes-admin-harness-secret-teams-writes-admin-harness-secret-wr"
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
  docker exec -i "$NET-pg" psql -U airflow -d "$db" -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
begin;
insert into slot_pool (id, pool, slots, description, include_deferred, team_name) values
  (960101, 'tw_global_pool', 2, 'Global pool', false, null);
insert into variable (id, key, val, description, is_encrypted, team_name) values
  (960101, 'tw_global_var', 'g', 'Global variable', false, null);
insert into connection (id, conn_id, conn_type, description, host, login, port, team_name,
                        extra, is_encrypted, is_extra_encrypted) values
  (960101, 'tw_global_conn', 'http', 'Global connection', 'global.invalid', null, 8080, null,
   null, false, false);
insert into asset (id, name, uri, "group", extra, created_at, updated_at) values
  (920003, 'tw_team_b_asset', 's3://tw/team-b', 'tw', '{}',
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00'),
  (920004, 'tw_teamless_asset', 's3://tw/teamless', 'tw', '{}',
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00');
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, allow_consumer_teams,
                                         allow_global_consumers, created_at, updated_at) values
  (920003, 'ui_parity_failed', 'prepare', null, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00'),
  (920004, 'ui_parity_states', 'state_success', null, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00');
insert into asset_dag_run_queue (target_dag_id, asset_event_id, asset_id, created_at) values
  ('ui_parity_healthy', 970001, 920001, '2026-01-15 12:00:00+00'),
  ('ui_parity_failed', 970001, 920001, '2026-01-15 12:00:01+00'),
  ('ui_parity_states', 970001, 920001, '2026-01-15 12:00:02+00'),
  ('ui_parity_healthy', 970002, 920002, '2026-01-15 12:00:03+00'),
  ('ui_parity_failed', 970002, 920002, '2026-01-15 12:00:04+00'),
  ('ui_parity_states', 970002, 920002, '2026-01-15 12:00:05+00');
insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result, mapped_length) values
  ('30000000-0000-4000-8000-000000000010', '20000000-0000-4000-8000-000000000007',
   'team_b_key', '{"b": true}', '2026-01-15 05:01:00+00', false, null),
  ('30000000-0000-4000-8000-000000000011', '20000000-0000-4000-8000-000000000010',
   'teamless_key', '"n"', '2026-01-15 11:55:00+00', false, null);
-- Archived attempts (working_set null): one beside a live row and one with no live successor.
insert into task_instance (
  id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
  working_set, archived_reason, pool, pool_slots, dag_version_id, updated_at
) values
  ('10000000-0000-4000-8000-0000000000a1', 'transform_b', 'ui_parity_healthy',
   'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
   'failed', 0, 0, null, 'retry', 'default_pool', 1, '00000000-0000-4000-8000-000000000001',
   '2026-01-15 06:00:00+00'),
  ('10000000-0000-4000-8000-0000000000a2', 'removed_task', 'ui_parity_healthy',
   'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
   'success', 1, 0, null, 'superseded', 'default_pool', 1, '00000000-0000-4000-8000-000000000001',
   '2026-01-15 06:00:00+00'),
  ('10000000-0000-4000-8000-0000000000a3', 'removed_hitl', 'ui_parity_healthy',
   'scheduled__2026-01-15T06:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
   'awaiting_input', 1, 0, null, 'superseded', 'default_pool', 1, '00000000-0000-4000-8000-000000000001',
   '2026-01-15 06:00:00+00'),
  ('10000000-0000-4000-8000-0000000000a4', 'state_awaiting_input', 'ui_parity_states',
   'scheduled__2026-01-15T11:00:00+00:00', -1, '00000000-0000-0000-0000-000000000000',
   'awaiting_input', 0, 0, null, 'superseded', 'default_pool', 1, '00000000-0000-4000-8000-000000000003',
   '2026-01-15 11:00:00+00');
insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result, mapped_length) values
  ('10000000-0000-4000-8000-0000000000b1', '10000000-0000-4000-8000-0000000000a1',
   'archived_transform_key', '"old"', '2026-01-15 06:00:00+00', false, null),
  ('10000000-0000-4000-8000-0000000000b2', '10000000-0000-4000-8000-0000000000a2',
   'archived_key', '1', '2026-01-15 06:00:00+00', false, null);
insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees,
                         created_at, responded_at, responded_by, chosen_options, params_input) values
  ('10000000-0000-4000-8000-0000000000a3', '["Approve", "Reject"]',
   'Removed archived task?', null, null, false, '{}',
   '[{"id": "team_a_op", "name": "team_a_op"}]', '2026-01-15 06:00:00+00',
   null, null, null, '{}');
update hitl_detail set assignees = '[{"id": "team_a_op", "name": "team_a_op"}]', params = '{}'
 where ti_id = '20000000-0000-4000-8000-000000000019';
update hitl_detail set assignees = '[{"id": "team_b_op", "name": "team_b_op"}]',
                       params = '{"note": {"value": "x", "description": null, "schema": {}}}'
 where ti_id = '20000000-0000-4000-8000-000000000035';
commit;
SQL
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
  printf '## pools\n'
  psql_db "$db" "select pool || '|' || slots || '|' || coalesce(description, '-') || '|' ||
                        include_deferred || '|' || coalesce(team_name, '-')
                   from slot_pool order by pool" |
    python3 "$TMP/normalize.py" --text
  printf '## variables\n'
  psql_db "$db" "select key || '|' || is_encrypted || '|' || coalesce(description, '-') || '|' ||
                        coalesce(team_name, '-')
                   from variable order by key" |
    python3 "$TMP/normalize.py" --text
  printf '## connections\n'
  psql_db "$db" "select conn_id || '|' || conn_type || '|' || coalesce(description, '-') || '|' ||
                        coalesce(host, '-') || '|' || coalesce(login, '-') || '|' ||
                        coalesce(schema, '-') || '|' || coalesce(port::text, '-') || '|' ||
                        coalesce(team_name, '-') || '|' || (password is not null) || '|' ||
                        is_encrypted || '|' || (extra is not null) || '|' || is_extra_encrypted
                   from connection order by conn_id" |
    python3 "$TMP/normalize.py" --text
  printf '## asset_state_store\n'
  psql_db "$db" "select asset_id || '|' || key || '|' || value || '|' ||
                        coalesce(updated_at::text, '-') || '|' ||
                        coalesce(last_updated_by_kind, '-') || '|' ||
                        coalesce(last_updated_by_dag_id, '-') || '|' ||
                        coalesce(last_updated_by_run_id, '-') || '|' ||
                        coalesce(last_updated_by_task_id, '-') || '|' ||
                        coalesce(last_updated_by_map_index::text, '-')
                   from asset_state_store order by asset_id, key" |
    python3 "$TMP/normalize.py" --text
  printf '## asset_dag_run_queue\n'
  psql_db "$db" "select target_dag_id || '|' || asset_id || '|' || asset_event_id || '|' ||
                        created_at::text
                   from asset_dag_run_queue order by target_dag_id, asset_event_id" |
    python3 "$TMP/normalize.py" --text
  printf '## xcom_v2\n'
  psql_db "$db" "select t.dag_id || '|' || t.run_id || '|' || t.task_id || '|' ||
                        t.region_index || '|' || x.key || '|' || x.value::text || '|' ||
                        x.timestamp::text || '|' || coalesce(x.dag_result::text, '-') || '|' ||
                        coalesce(x.mapped_length::text, '-')
                   from xcom_v2 x join task_instance t on t.id = x.task_instance_id
                  order by t.dag_id, t.run_id, t.task_id, t.region_index, x.key" |
    python3 "$TMP/normalize.py" --text
  printf '## hitl_detail\n'
  psql_db "$db" "select t.dag_id || '|' || t.run_id || '|' || t.task_id || '|' ||
                        t.region_index || '|' || coalesce(h.responded_by::text, '-') || '|' ||
                        coalesce(h.responded_at::text, '-') || '|' ||
                        coalesce(h.chosen_options::text, '-') || '|' || h.params_input::text || '|' ||
                        (h.responded_at is not null)::text
                   from hitl_detail h join task_instance t on t.id = h.ti_id
                  order by t.dag_id, t.run_id, t.task_id, t.region_index" |
    python3 "$TMP/normalize.py" --text
  printf '## hitl_task_instances\n'
  psql_db "$db" "select dag_id || '|' || run_id || '|' || task_id || '|' || region_index || '|' ||
                        coalesce(state, '-') || '|' || try_number || '|' ||
                        coalesce(working_set::text, '-')
                   from task_instance
                  where (dag_id = 'ui_parity_states' and task_id = 'state_awaiting_input')
                     or (dag_id = 'ui_parity_mapped' and task_id = 'mapped_hitl')
                  order by dag_id, run_id, task_id, region_index, try_number" |
    python3 "$TMP/normalize.py" --text
  printf '## materialized_runs\n'
  psql_db "$db" "select dag_id || '|' || run_id || '|' || coalesce(state, '-') || '|' ||
                        coalesce(run_type, '-') || '|' || coalesce(triggered_by, '-') || '|' ||
                        coalesce(triggering_user_name, '-') || '|' || coalesce(conf::text, '-') || '|' ||
                        coalesce(logical_date::text, '-') || '|' || coalesce(run_after::text, '-')
                   from dag_run where run_id in ('tw_mat_a', 'tw_mat_a2', 'tw_mat_b', 'tw_mat_n')
                  order by run_id" |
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

run_sequence() {
  local base="$1" db="$2"
  local H=/api/v2/dags/ui_parity_healthy F=/api/v2/dags/ui_parity_failed
  local S=/api/v2/dags/ui_parity_states M=/api/v2/dags/ui_parity_mapped

  # Pools.
  call "$base" team_a_op "$TEAM_A" pool-create-a POST /api/v2/pools '{"name":"tw_a_pool","slots":3,"description":"A pool","include_deferred":false,"team_name":"team_a"}'
  call "$base" team_b_op "$TEAM_B" pool-create-b POST /api/v2/pools '{"name":"tw_b_pool","slots":4,"include_deferred":false,"team_name":"team_b"}'
  call "$base" op_none "$OP_NONE" pool-create-global POST /api/v2/pools '{"name":"tw_n_pool","slots":2}'
  call "$base" team_a_op "$TEAM_A" pool-create-other POST /api/v2/pools '{"name":"tw_denied_pool","slots":1,"team_name":"team_b"}'
  call "$base" team_a_op "$TEAM_A" pool-create-ghost POST /api/v2/pools '{"name":"tw_ghost_pool","slots":1,"team_name":"ghost"}'
  call "$base" viewer_a "$VIEWER_A" pool-create-bad-team POST /api/v2/pools '{"name":"tw_bad_team_pool","slots":1,"team_name":123}'
  call "$base" viewer_a "$VIEWER_A" pool-create-viewer POST /api/v2/pools '{"name":"tw_viewer_pool","slots":1}'
  call "$base" team_a_op "$TEAM_A" pool-patch-own PATCH /api/v2/pools/ui_parity_pool '{"pool":"ui_parity_pool","slots":6,"description":"A patched","include_deferred":true}'
  call "$base" team_b_op "$TEAM_B" pool-patch-other PATCH /api/v2/pools/ui_parity_pool '{"pool":"ui_parity_pool","slots":6,"description":"nope","include_deferred":true}'
  call "$base" team_a_op "$TEAM_A" pool-patch-b-other PATCH /api/v2/pools/ui_parity_team_b_pool '{"pool":"ui_parity_team_b_pool","slots":5,"include_deferred":false}'
  call "$base" team_a_op "$TEAM_A" pool-patch-clear PATCH /api/v2/pools/tw_a_pool '{"pool":"tw_a_pool","slots":5,"include_deferred":false,"team_name":null}'
  call "$base" team_b_op "$TEAM_B" pool-patch-set-b PATCH /api/v2/pools/tw_a_pool '{"pool":"tw_a_pool","slots":7,"include_deferred":false,"team_name":"team_b"}'
  call "$base" team_a_op "$TEAM_A" pool-patch-b-denied PATCH /api/v2/pools/tw_a_pool '{"pool":"tw_a_pool","slots":9,"include_deferred":false}'
  call "$base" team_a_op "$TEAM_A" pool-patch-mismatch PATCH /api/v2/pools/ui_parity_pool '{"pool":"wrong","slots":2,"include_deferred":false}'
  call "$base" team_a_op "$TEAM_A" pool-patch-missing PATCH /api/v2/pools/missing_pool '{"pool":"missing_pool","slots":2,"include_deferred":false}'
  call "$base" admin "$ADMIN" pool-patch-admin-move PATCH /api/v2/pools/tw_b_pool '{"pool":"tw_b_pool","slots":8,"description":"Admin move","include_deferred":false,"team_name":"team_a"}'
  call "$base" team_a_op "$TEAM_A" pool-delete-own DELETE /api/v2/pools/ui_parity_pool
  call "$base" team_a_op "$TEAM_A" pool-delete-again DELETE /api/v2/pools/ui_parity_pool
  call "$base" team_a_op "$TEAM_A" pool-delete-other DELETE /api/v2/pools/ui_parity_team_b_pool
  call "$base" team_a_op "$TEAM_A" pool-delete-default DELETE /api/v2/pools/default_pool
  call "$base" team_b_op "$TEAM_B" pool-delete-moved DELETE /api/v2/pools/tw_a_pool
  call "$base" op_none "$OP_NONE" pool-delete-global DELETE /api/v2/pools/tw_n_pool

  # Variables.
  call "$base" team_a_op "$TEAM_A" var-create-a POST /api/v2/variables '{"key":"tw_a_var","value":"a1","description":"A var","team_name":"team_a"}'
  call "$base" team_b_op "$TEAM_B" var-create-b POST /api/v2/variables '{"key":"tw_b_var","value":"b1","team_name":"team_b"}'
  call "$base" op_none "$OP_NONE" var-create-global POST /api/v2/variables '{"key":"tw_n_var","value":"n1"}'
  call "$base" team_a_op "$TEAM_A" var-create-ghost POST /api/v2/variables '{"key":"tw_ghost_var","value":"x","team_name":"ghost"}'
  call "$base" viewer_a "$VIEWER_A" var-create-viewer-ghost POST /api/v2/variables '{"key":"tw_viewer_ghost","value":"x","team_name":"ghost"}'
  call "$base" team_a_op "$TEAM_A" var-create-other POST /api/v2/variables '{"key":"tw_denied_var","value":"x","team_name":"team_b"}'
  call "$base" team_a_op "$TEAM_A" var-create-bad-team POST /api/v2/variables '{"key":"tw_bad_team_var","value":"x","team_name":123}'
  call "$base" viewer_a "$VIEWER_A" var-create-viewer POST /api/v2/variables '{"key":"tw_viewer_var","value":"x"}'
  call "$base" team_a_op "$TEAM_A" var-create-duplicate POST /api/v2/variables '{"key":"tw_a_var","value":"a2","team_name":"team_a"}'
  call "$base" team_a_op "$TEAM_A" var-patch-own PATCH /api/v2/variables/ui_parity_greeting '{"key":"ui_parity_greeting","value":"hello patched"}'
  call "$base" viewer_a "$VIEWER_A" var-patch-viewer PATCH /api/v2/variables/ui_parity_greeting '{"key":"ui_parity_greeting","value":"nope"}'
  call "$base" team_a_op "$TEAM_A" var-patch-other PATCH /api/v2/variables/ui_parity_thresholds '{"key":"ui_parity_thresholds","value":"{}"}'
  call "$base" team_a_op "$TEAM_A" var-patch-clear PATCH /api/v2/variables/tw_a_var '{"key":"tw_a_var","value":"a3","team_name":null}'
  call "$base" team_b_op "$TEAM_B" var-patch-set-b PATCH /api/v2/variables/tw_a_var '{"key":"tw_a_var","value":"a4","team_name":"team_b"}'
  call "$base" team_a_op "$TEAM_A" var-patch-b-denied PATCH /api/v2/variables/tw_a_var '{"key":"tw_a_var","value":"a5"}'
  call "$base" team_a_op "$TEAM_A" var-patch-mismatch PATCH /api/v2/variables/ui_parity_greeting '{"key":"wrong","value":"x"}'
  call "$base" team_a_op "$TEAM_A" var-patch-missing PATCH /api/v2/variables/missing_var '{"key":"missing_var","value":"x"}'
  call "$base" team_a_op "$TEAM_A" var-delete-own DELETE /api/v2/variables/ui_parity_greeting
  call "$base" team_a_op "$TEAM_A" var-delete-again DELETE /api/v2/variables/ui_parity_greeting
  call "$base" team_a_op "$TEAM_A" var-delete-other DELETE /api/v2/variables/ui_parity_thresholds
  call "$base" team_b_op "$TEAM_B" var-delete-b DELETE /api/v2/variables/ui_parity_thresholds
  call "$base" op_none "$OP_NONE" var-delete-global DELETE /api/v2/variables/tw_n_var

  # Connections.
  call "$base" team_a_op "$TEAM_A" conn-create-a POST /api/v2/connections '{"connection_id":"tw_a_conn","conn_type":"http","description":"A conn","host":"a.invalid","login":"u","password":"secret","port":8080,"extra":"{\"a\":1}","team_name":"team_a"}'
  call "$base" team_b_op "$TEAM_B" conn-create-b POST /api/v2/connections '{"connection_id":"tw_b_conn","conn_type":"http","host":"b.invalid","team_name":"team_b"}'
  call "$base" op_none "$OP_NONE" conn-create-global POST /api/v2/connections '{"connection_id":"tw_n_conn","conn_type":"http"}'
  call "$base" team_a_op "$TEAM_A" conn-create-ghost POST /api/v2/connections '{"connection_id":"tw_ghost_conn","conn_type":"http","team_name":"ghost"}'
  call "$base" viewer_a "$VIEWER_A" conn-create-viewer-ghost POST /api/v2/connections '{"connection_id":"tw_viewer_ghost","conn_type":"http","team_name":"ghost"}'
  call "$base" team_a_op "$TEAM_A" conn-create-other POST /api/v2/connections '{"connection_id":"tw_denied_conn","conn_type":"http","team_name":"team_b"}'
  call "$base" viewer_a "$VIEWER_A" conn-create-viewer POST /api/v2/connections '{"connection_id":"tw_viewer_conn","conn_type":"http"}'
  call "$base" team_a_op "$TEAM_A" conn-create-bad-team POST /api/v2/connections '{"connection_id":"tw_bad_team_conn","conn_type":"http","team_name":123}'
  call "$base" team_a_op "$TEAM_A" conn-patch-own PATCH /api/v2/connections/tw_a_conn '{"connection_id":"tw_a_conn","conn_type":"http","host":"new.invalid","description":"A2"}'
  call "$base" team_a_op "$TEAM_A" conn-patch-clear PATCH /api/v2/connections/tw_a_conn '{"connection_id":"tw_a_conn","conn_type":"http","team_name":null}'
  call "$base" team_b_op "$TEAM_B" conn-patch-set-b PATCH /api/v2/connections/tw_a_conn '{"connection_id":"tw_a_conn","conn_type":"http","team_name":"team_b"}'
  call "$base" team_a_op "$TEAM_A" conn-patch-b-denied PATCH /api/v2/connections/tw_a_conn '{"connection_id":"tw_a_conn","conn_type":"http"}'
  call "$base" team_a_op "$TEAM_A" conn-patch-mismatch PATCH /api/v2/connections/ui_parity_http '{"connection_id":"wrong","conn_type":"http"}'
  call "$base" team_a_op "$TEAM_A" conn-patch-missing PATCH /api/v2/connections/missing_conn '{"connection_id":"missing_conn","conn_type":"http"}'
  call "$base" team_a_op "$TEAM_A" conn-delete-other DELETE /api/v2/connections/ui_parity_postgres
  call "$base" team_a_op "$TEAM_A" conn-delete-own DELETE /api/v2/connections/ui_parity_http
  call "$base" team_a_op "$TEAM_A" conn-delete-again DELETE /api/v2/connections/ui_parity_http
  call "$base" team_b_op "$TEAM_B" conn-delete-b DELETE /api/v2/connections/ui_parity_postgres
  call "$base" op_none "$OP_NONE" conn-delete-global DELETE /api/v2/connections/tw_n_conn
  call "$base" team_b_op "$TEAM_B" conn-delete-moved DELETE /api/v2/connections/tw_a_conn

  # Assets: materialize.
  call "$base" team_b_op "$TEAM_B" mat-denied POST /api/v2/assets/920001/materialize '{"dag_run_id":"tw_mat_b_denied","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" mat-a POST /api/v2/assets/920001/materialize '{"dag_run_id":"tw_mat_a","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" mat-b-denied POST /api/v2/assets/920003/materialize '{"dag_run_id":"tw_mat_b_denied2","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" team_b_op "$TEAM_B" mat-b POST /api/v2/assets/920003/materialize '{"dag_run_id":"tw_mat_b","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" op_none "$OP_NONE" mat-teamless POST /api/v2/assets/920004/materialize '{"dag_run_id":"tw_mat_n","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" mat-teamless-a POST /api/v2/assets/920004/materialize '{"dag_run_id":"tw_mat_a2","logical_date":"2026-01-18T06:00:00Z","run_after":"2026-01-18T06:00:00Z"}'
  call "$base" team_a_op "$TEAM_A" mat-missing POST /api/v2/assets/999999/materialize '{"dag_run_id":"tw_mat_missing","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" viewer_a "$VIEWER_A" mat-viewer POST /api/v2/assets/920001/materialize '{"dag_run_id":"tw_mat_viewer","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'
  call "$base" op_none "$OP_NONE" mat-teamless-op POST /api/v2/assets/920001/materialize '{"dag_run_id":"tw_mat_op","logical_date":"2026-01-17T06:00:00Z","run_after":"2026-01-17T06:00:00Z"}'

  # Assets: state store.
  call "$base" team_b_op "$TEAM_B" store-put-b PUT /api/v2/assets/920001/state-store/tw_k '{"value":{"x":1}}'
  call "$base" team_a_op "$TEAM_A" store-put-a PUT /api/v2/assets/920001/state-store/a/b '{"value":"two"}'
  call "$base" team_a_op "$TEAM_A" store-delete-key DELETE /api/v2/assets/920001/state-store/tw_k
  call "$base" team_b_op "$TEAM_B" store-clear DELETE /api/v2/assets/920001/state-store
  call "$base" team_a_op "$TEAM_A" store-put-final PUT /api/v2/assets/920001/state-store/tw_final '{"value":"kept"}'
  call "$base" team_a_op "$TEAM_A" store-missing-asset PUT /api/v2/assets/999999/state-store/k '{"value":1}'
  call "$base" team_a_op "$TEAM_A" store-clear-missing DELETE /api/v2/assets/999999/state-store
  call "$base" viewer_a "$VIEWER_A" store-put-viewer PUT /api/v2/assets/920001/state-store/k '{"value":1}'
  call "$base" team_a_op "$TEAM_A" store-bad-id PUT /api/v2/assets/x/state-store/k '{"value":1}'

  # Assets: queuedEvents deletes.
  call "$base" viewer_a "$VIEWER_A" queue-asset-viewer DELETE /api/v2/assets/920001/queuedEvents
  call "$base" team_a_op "$TEAM_A" queue-asset-a DELETE /api/v2/assets/920001/queuedEvents
  call "$base" team_b_op "$TEAM_B" queue-asset-b DELETE /api/v2/assets/920001/queuedEvents
  call "$base" team_a_op "$TEAM_A" queue-asset-empty DELETE /api/v2/assets/920001/queuedEvents
  call "$base" op_none "$OP_NONE" queue-asset-op-empty DELETE /api/v2/assets/920001/queuedEvents
  call "$base" viewer_a "$VIEWER_A" queue-dag-viewer DELETE "$H/assets/queuedEvents"
  call "$base" team_b_op "$TEAM_B" queue-dag-other DELETE "$H/assets/queuedEvents"
  call "$base" team_a_op "$TEAM_A" queue-dag-own DELETE "$H/assets/queuedEvents"
  call "$base" team_a_op "$TEAM_A" queue-dag-empty DELETE "$H/assets/queuedEvents"
  call "$base" team_a_op "$TEAM_A" queue-dag-asset-other DELETE "$F/assets/920002/queuedEvents"
  call "$base" team_b_op "$TEAM_B" queue-dag-asset-own DELETE "$F/assets/920002/queuedEvents"
  call "$base" team_b_op "$TEAM_B" queue-dag-asset-empty DELETE "$F/assets/920002/queuedEvents"
  call "$base" team_a_op "$TEAM_A" queue-dag-missing DELETE "/api/v2/dags/missing/assets/queuedEvents"

  # REST XCom writes.
  local XH="$H/dagRuns/$RUN_H/taskInstances/transform_b/xcomEntries"
  local XHF="$F/dagRuns/$RUN_F/taskInstances/failing_task/xcomEntries"
  local XS="$S/dagRuns/$RUN_S/taskInstances/state_success/xcomEntries"
  call "$base" team_a_op "$TEAM_A" xcom-post-a POST "$XH" '{"key":"tw_xcom_a","value":{"n":1}}'
  call "$base" team_a_op "$TEAM_A" xcom-post-dup POST "$XH" '{"key":"tw_xcom_a","value":2}'
  call "$base" team_b_op "$TEAM_B" xcom-post-other POST "$XH" '{"key":"tw_xcom_no","value":1}'
  call "$base" viewer_a "$VIEWER_A" xcom-post-viewer POST "$XH" '{"key":"tw_xcom_viewer","value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-post-b POST "$XHF" '{"key":"tw_xcom_no","value":1}'
  call "$base" team_b_op "$TEAM_B" xcom-post-b-own POST "$XHF" '{"key":"tw_xcom_b","value":true}'
  call "$base" op_none "$OP_NONE" xcom-post-teamless POST "$XS" '{"key":"tw_xcom_n","value":"n"}'
  call "$base" team_a_op "$TEAM_A" xcom-post-loop POST "$XH" '{"key":"_airflow_loop_decision_reason","value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-post-reserved-value POST "$XH" '{"key":"tw_bad_value","value":{"__var":1}}'
  call "$base" team_a_op "$TEAM_A" xcom-post-empty-key POST "$XH" '{"key":"","value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-missing-ti PATCH "$H/dagRuns/$RUN_H/taskInstances/missing_task/xcomEntries/k" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-post-missing-task POST "$H/dagRuns/$RUN_H/taskInstances/missing_task/xcomEntries" '{"key":"k","value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-post-missing-run POST "$H/dagRuns/missing_run/taskInstances/transform_b/xcomEntries" '{"key":"k","value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-post-missing-dag POST "/api/v2/dags/missing/dagRuns/r/taskInstances/t/xcomEntries" '{"key":"k","value":1}'
  local XE="$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries"
  call "$base" team_a_op "$TEAM_A" xcom-patch-own PATCH "$XE/return_value" '{"value":99}'
  call "$base" team_b_op "$TEAM_B" xcom-patch-other PATCH "$XE/return_value" '{"value":100}'
  call "$base" viewer_a "$VIEWER_A" xcom-patch-viewer PATCH "$XE/return_value" '{"value":101}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-b PATCH "$XHF/team_b_key" '{"value":"nope"}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-archived-duplicate PATCH "$XH/archived_transform_key" '{"value":2}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-archived-only PATCH "$H/dagRuns/$RUN_H/taskInstances/removed_task/xcomEntries/archived_key" '{"value":2}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-missing PATCH "$XE/nope" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-patch-loop PATCH "$XE/_airflow_loop_x" '{"value":1}'
  call "$base" team_a_op "$TEAM_A" xcom-delete-other DELETE "$XE/records"
  call "$base" team_b_op "$TEAM_B" xcom-delete-other-b DELETE "$XE/records"
  call "$base" viewer_a "$VIEWER_A" xcom-delete-viewer DELETE "$XE/records"
  call "$base" team_a_op "$TEAM_A" xcom-delete-own DELETE "$XE/records"
  call "$base" team_a_op "$TEAM_A" xcom-delete-again DELETE "$XE/records"
  call "$base" team_b_op "$TEAM_B" xcom-delete-b-own DELETE "$XHF/team_b_key"
  call "$base" op_none "$OP_NONE" xcom-delete-teamless DELETE "$XS/teamless_key"
  call "$base" team_a_op "$TEAM_A" xcom-delete-archived-only DELETE "$H/dagRuns/$RUN_H/taskInstances/removed_task/xcomEntries/archived_key"
  call "$base" team_a_op "$TEAM_A" xcom-delete-missing DELETE "$XE/nope"

  # REST HITL PATCH.
  local HS="$S/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails"
  local HM="$M/dagRuns/$RUN_M/taskInstances/mapped_hitl/1/hitlDetails"
  call "$base" admin "$ADMIN" hitl-states-admin PATCH "$HS" '{"chosen_options":["Approve"]}'
  call "$base" viewer_a "$VIEWER_A" hitl-states-viewer PATCH "$HS" '{"chosen_options":["Approve"]}'
  call "$base" team_b_op "$TEAM_B" hitl-states-other PATCH "$HS" '{"chosen_options":["Approve"]}'
  call "$base" team_a_op "$TEAM_A" hitl-states-own PATCH "$HS" '{"chosen_options":["Approve"],"params_input":{}}'
  call "$base" team_a_op "$TEAM_A" hitl-states-again PATCH "$HS" '{"chosen_options":["Reject"]}'
  call "$base" team_a_op "$TEAM_A" hitl-mapped-a-denied PATCH "$HM" '{"chosen_options":["Approve"]}'
  call "$base" viewer_a "$VIEWER_A" hitl-mapped-viewer PATCH "$HM" '{"chosen_options":["Approve"]}'
  call "$base" team_b_op "$TEAM_B" hitl-mapped-invalid PATCH "$HM" '{"chosen_options":["Nope"]}'
  call "$base" team_b_op "$TEAM_B" hitl-mapped-wrong-params PATCH "$HM" '{"chosen_options":["Approve"],"params_input":{"other":"x"}}'
  call "$base" team_b_op "$TEAM_B" hitl-mapped-own PATCH "$HM" '{"chosen_options":["Approve"],"params_input":{"note":"hello"}}'
  call "$base" team_b_op "$TEAM_B" hitl-mapped-again PATCH "$HM" '{"chosen_options":["Reject"]}'
  call "$base" team_b_op "$TEAM_B" hitl-mapped-missing-index PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_hitl/7/hitlDetails" '{"chosen_options":["Approve"]}'
  call "$base" team_a_op "$TEAM_A" hitl-archived-only PATCH "$H/dagRuns/$RUN_H/taskInstances/removed_hitl/-1/hitlDetails" '{"chosen_options":["Approve"]}'
  call "$base" team_a_op "$TEAM_A" hitl-missing-dag PATCH "/api/v2/dags/missing/dagRuns/r/taskInstances/t/-1/hitlDetails" '{"chosen_options":["Approve"]}'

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
echo "teams-writes-admin: $(grep -c '^###' "$TMP/ref.out") calls match 3.4.1, 0 fallbacks"
