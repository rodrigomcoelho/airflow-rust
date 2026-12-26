#!/usr/bin/env bash
# Multi-team REST/UI bulk writes: native REST PATCH /dags/bulk, PATCH /dags, bulk Dag Runs and
# Task Instances, bulk Variables and Connections, extended clearDagRuns, and the six bridged
# `/ui/api/*` bulk Dioxus server functions must match Airflow 3.4.1 byte for byte (status, body,
# DB rows, action_log rows) for SimpleAuthManager callers in two teams, a Viewer, a team-less Op
# and an admin. Non-multi-team and FAB + multi_team stay unchanged.
# A/B against two seeded metadata databases: the reference api-server answers one; the Rust front
# door (against the other) proxies its own original to the reference, which is only allowed for
# auth/health and would be recorded in the fallback log.
#
# Starts its own PostgreSQL and reference api-server, then the Rust front door. Needs
# `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-writes-bulk
PG_PORT="${TEAMS_WRITES_BULK_PG_PORT:-19050}"
REF_PORT="${TEAMS_WRITES_BULK_REF_PORT:-19048}"
RUST_PORT="${TEAMS_WRITES_BULK_RUST_PORT:-19049}"
RUST_NM_PORT="${TEAMS_WRITES_BULK_NM_PORT:-19051}"
RUST_FAB_PORT="${TEAMS_WRITES_BULK_FAB_PORT:-19052}"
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
    value = re.sub(r"(look for ID )[A-Za-z0-9]{8}", r"\1<id>", value)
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
        if (
            "--ui" in sys.argv
            and isinstance(value, dict)
            and "message" in value
            and "code" in value
            and "detail" not in value
        ):
            message = value.get("message")
            detail = message
            if isinstance(message, str) and message[:1] in "[{":
                try:
                    detail = json.loads(message)
                except json.JSONDecodeError:
                    pass
            value = {"detail": detail}
        printed = json.dumps(walk(value), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        print(norm_string(printed))
PY

settle=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
  "AIRFLOW__CORE__MULTI_TEAM=True"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__CORE__TEST_CONNECTION=Enabled"
  "AIRFLOW__API__SECRET_KEY=teams-writes-bulk-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-writes-bulk-harness-secret-teams-writes-bulk-harness-secret-1234"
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
insert into asset (id, name, uri, "group", extra, created_at, updated_at) values
  (920005, 'tw_ui_events', 's3://tw/events', 'tw', '{}',
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00');
insert into task_outlet_asset_reference (asset_id, dag_id, task_id, allow_consumer_teams,
                                         allow_global_consumers, created_at, updated_at) values
  (920003, 'ui_parity_failed', 'prepare', null, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00'),
  (920004, 'ui_parity_states', 'state_success', null, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00');
insert into dag_schedule_asset_reference (asset_id, dag_id, allow_producer_teams,
                                          allow_global_producers, created_at, updated_at) values
  (920005, 'ui_parity_healthy', null, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00'),
  (920005, 'ui_parity_failed', '["team_a"]'::json, true,
   '2026-01-10 09:00:00+00', '2026-01-15 06:00:00+00'),
  (920005, 'ui_parity_states', null, true,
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

PARSE_TOKEN="$(docker exec "$NET-api" python3 -c 'import sys; from itsdangerous import URLSafeSerializer; print(URLSafeSerializer(sys.argv[1]).dumps({"bundle_name": sys.argv[2], "relative_fileloc": sys.argv[3]}))' teams-writes-bulk-harness ui_parity ui_parity_healthy.py)"

stop_front
env "${settle[@]}" PORT="$RUST_PORT" \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow_rust" \
  RUST_API_METADATA_CHILD="docker exec -i -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@$NET-pg/airflow_rust -e AIRFLOW__CORE__TEST_CONNECTION=Enabled $NET-api python3.13 /opt/airflow/scripts/metadata_child.py" \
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
  printf '## asset_event\n'
  psql_db "$db" "select id || '|' || asset_id || '|' || coalesce(extra::text, '-') || '|' ||
                        coalesce(partition_key, '-') || '|' || coalesce(source_task_id, '-') || '|' ||
                        coalesce(source_dag_id, '-') || '|' || coalesce(source_run_id, '-') || '|' ||
                        source_map_index || '|' || "timestamp"::text
                   from asset_event order by id" |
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

SIDE=""
send() {
  local base="$1" token="$2" method="$3" path="$4" body="$5" referer="$6" ui_flag="$7"
  local args=(-sS -o "$TMP/body" -w '%{http_code}' -X "$method" -H "Authorization: Bearer $token")
  if [ "$body" != "-" ]; then
    args+=(-H 'Content-Type: application/json' -d "$body")
  fi
  if [ -n "$referer" ]; then
    args+=(-H 'Referer: http://airflow-ui/')
  fi
  local code
  code="$(curl "${args[@]}" "$base$path")"
  echo "status=$code"
  python3 "$TMP/normalize.py" $ui_flag < "$TMP/body"
  echo
}

# step who token label rest-method rest-path rest-body ui-method ui-path ui-body [referer]
# On the reference side the REST equivalent runs; on the Rust side the Dioxus UI request runs.
step() {
  local who="$1" token="$2" label="$3"
  local rest_method="$4" rest_path="$5" rest_body="$6"
  local ui_method="$7" ui_path="$8" ui_body="$9"
  local referer="${10-}"
  printf '### %s %s\n' "$who" "$label"
  if [ "$SIDE" = ref ]; then
    send "$REF" "$token" "$rest_method" "$rest_path" "$rest_body" "$referer" ""
  else
    send "$RUST" "$token" "$ui_method" "$ui_path" "$ui_body" "" "--ui"
  fi
}


step_ti_clear_multi() {
  local label="$1" token="$2" ui_body="$3" b1="$4" b2="$5"
  printf '### team_a_op %s\n' "$label"
  if [ "$SIDE" = ref ]; then
    local c1 c2
    c1="$(curl -sS -o "$TMP/m1" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' -d "$b1" \
      "$REF/api/v2/dags/ui_parity_healthy/clearTaskInstances")"
    c2="$(curl -sS -o "$TMP/m2" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' -d "$b2" \
      "$REF/api/v2/dags/ui_parity_states/clearTaskInstances")"
    [ "$c1" = "$c2" ] || { echo "status=$c1/$c2"; }
    echo "status=$c1"
    python3 - "$TMP/m1" "$TMP/m2" "$TMP/merged" <<'PY'
import json, sys
items = []
for path in sys.argv[1:3]:
    body = json.load(open(path))
    items.extend(body.get("task_instances", []))
merged = {
    "task_instances": items,
    "total_entries": len(items),
    "total_entries_limit": None,
    "next_cursor": None,
    "previous_cursor": None,
}
json.dump(merged, open(sys.argv[3], "w"), ensure_ascii=False, separators=(",", ":"))
PY
    python3 "$TMP/normalize.py" < "$TMP/merged"
    echo
  else
    send "$RUST" "$token" "POST" "/ui/api/task_instances/clear" "$ui_body" "" "--ui"
  fi
}

run_sequence() {
  local H=/api/v2/dags/ui_parity_healthy F=/api/v2/dags/ui_parity_failed
  local S=/api/v2/dags/ui_parity_states M=/api/v2/dags/ui_parity_mapped
  local U=/ui/api
  local H_RUN='scheduled__2026-01-15T06:00:00+00:00'
  local F_RUN='scheduled__2026-01-15T05:00:00+00:00'
  local S_RUN='scheduled__2026-01-15T11:00:00+00:00'
  local M_RUN='scheduled__2026-01-15T07:00:00+00:00'

  # ---------------------------------------------------------------------------------------
  # PATCH /api/v2/dags/bulk
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" dags-bulk-pause-own \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-drain-teamless \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_states","scheduling_state":"draining"}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_states","scheduling_state":"draining"}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-active-own \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","scheduling_state":"active"}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","scheduling_state":"active"}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-other \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","is_paused":true}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","is_paused":true}]}]}'
  step viewer_a "$VIEWER_A" dags-bulk-viewer \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}'
  step op_none "$OP_NONE" dags-bulk-none \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","is_paused":true}]}]}'
  step admin "$ADMIN" dags-bulk-admin-other \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","is_paused":true},{"dag_id":"ui_parity_failed","is_paused":false}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","is_paused":true},{"dag_id":"ui_parity_failed","is_paused":false}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-missing-fail \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","scheduling_state":"active"},{"dag_id":"missing"}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","scheduling_state":"active"},{"dag_id":"missing"}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-missing-skip \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","is_paused":false},{"dag_id":"missing"}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","is_paused":false},{"dag_id":"missing"}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-create-405 \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"create","entities":[{"dag_id":"new_dag","is_paused":true}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"create","entities":[{"dag_id":"new_dag","is_paused":true}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-delete-405 \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"delete","entities":["ui_parity_healthy"]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"delete","entities":["ui_parity_healthy"]}]}'
  step team_a_op "$TEAM_A" dags-bulk-invalid \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy"}]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy"}]}]}'
  step team_a_op "$TEAM_A" dags-bulk-bad-action \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"bogus","entities":[]}]}' \
    PATCH /api/v2/dags/bulk '{"actions":[{"action":"bogus","entities":[]}]}'

  # ---------------------------------------------------------------------------------------
  # PATCH /api/v2/dags (multi-Dag filter patch)
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" patch-dags-own \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":true}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":true}'
  step team_a_op "$TEAM_A" patch-dags-teamless \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_states&update_mask=is_paused' '{"is_paused":true}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_states&update_mask=is_paused' '{"is_paused":true}'
  step team_a_op "$TEAM_A" patch-dags-other \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_failed&update_mask=is_paused' '{"is_paused":true}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_failed&update_mask=is_paused' '{"is_paused":true}'
  step viewer_a "$VIEWER_A" patch-dags-viewer \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":true}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":true}'
  step team_a_op "$TEAM_A" patch-dags-restore \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":false}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy&update_mask=is_paused' '{"is_paused":false}'
  step team_a_op "$TEAM_A" patch-dags-restore-teamless \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_states&update_mask=is_paused' '{"is_paused":false}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_states&update_mask=is_paused' '{"is_paused":false}'
  step team_a_op "$TEAM_A" patch-dags-mask-invalid \
    PATCH '/api/v2/dags?update_mask=is_paused&update_mask=scheduling_state' '{"is_paused":true}' \
    PATCH '/api/v2/dags?update_mask=is_paused&update_mask=scheduling_state' '{"is_paused":true}'
  step team_a_op "$TEAM_A" patch-dags-both-fields \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy' '{"is_paused":true,"scheduling_state":"paused"}' \
    PATCH '/api/v2/dags?dag_id_pattern=ui_parity_healthy' '{"is_paused":true,"scheduling_state":"paused"}'
  step admin "$ADMIN" patch-dags-missing-pattern \
    PATCH '/api/v2/dags?dag_id_pattern=nope&update_mask=is_paused' '{"is_paused":true}' \
    PATCH '/api/v2/dags?dag_id_pattern=nope&update_mask=is_paused' '{"is_paused":true}'

  # ---------------------------------------------------------------------------------------
  # PATCH /api/v2/dags/{dag_id}/dagRuns (BulkDagRunService)
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" runs-bulk-note-own \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","state":null,"note":"bulk run note"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","state":null,"note":"bulk run note"}]}]}'
  step team_b_op "$TEAM_B" runs-bulk-note-own-f \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","state":null,"note":"bulk run note b"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","state":null,"note":"bulk run note b"}]}]}'
  step team_b_op "$TEAM_B" runs-bulk-other \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"}]}]}'
  step viewer_a "$VIEWER_A" runs-bulk-viewer \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-path-concrete \
    PATCH "$S/dagRuns" '{"actions":[{"action":"update","entities":[{"dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","note":"states note"}]}]}' \
    PATCH "$S/dagRuns" '{"actions":[{"action":"update","entities":[{"dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","note":"states note"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-missing-fail \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"nope"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-missing-skip \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"bulk run note 2"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","note":"bulk run note 2"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-string-update \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":["a.run"]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":["a.run"]}]}'
  step team_a_op "$TEAM_A" trigger-bulk-del-1 \
    POST "$H/dagRuns" '{"dag_run_id":"bulk_del_1","logical_date":"2026-01-18T06:00:00Z"}' \
    POST "$H/dagRuns" '{"dag_run_id":"bulk_del_1","logical_date":"2026-01-18T06:00:00Z"}'
  step team_a_op "$TEAM_A" trigger-bulk-del-2 \
    POST "$H/dagRuns" '{"dag_run_id":"bulk_del_2","logical_date":"2026-01-19T06:00:00Z"}' \
    POST "$H/dagRuns" '{"dag_run_id":"bulk_del_2","logical_date":"2026-01-19T06:00:00Z"}'
  step team_a_op "$TEAM_A" runs-bulk-delete-own \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"}]}]}'
  step team_b_op "$TEAM_B" runs-bulk-delete-other \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_2"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_2"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-delete-missing-fail \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing_del"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"},{"dag_id":"ui_parity_healthy","dag_run_id":"missing_del"}]}]}'
  step team_a_op "$TEAM_A" runs-bulk-delete-skip \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"},{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_2"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_1"},{"dag_id":"ui_parity_healthy","dag_run_id":"bulk_del_2"}]}]}'
  # UI dag_runs/bulk through the bridge.
  step team_a_op "$TEAM_A" runs-bulk-ui-update-own \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","state":null,"note":"ui bulk run note"}]}]}' \
    POST "$U/dag_runs/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","state":null,"note":"ui bulk run note"}],"update_mask":null}}'
  step team_a_op "$TEAM_A" runs-bulk-ui-delete-missing \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"missing_ui_del","state":null,"note":null}]}]}' \
    POST "$U/dag_runs/bulk" '{"request":{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"missing_ui_del","state":null,"note":null}],"update_mask":null}}'
  step team_a_op "$TEAM_A" runs-bulk-ui-update-other \
    PATCH /api/v2/dags/~/dagRuns '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","state":null,"note":"nope"}]}]}' \
    POST "$U/dag_runs/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","state":null,"note":"nope"}],"update_mask":null}}'

  # ---------------------------------------------------------------------------------------
  # REST bulk task instances
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" ti-bulk-rest-mixed-team \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"own load"},{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","note":"other"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"own load"},{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","note":"other"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-path-own-entity-other \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","note":"other2"}]}]}' \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","note":"other2"}]}]}'
  step team_b_op "$TEAM_B" ti-bulk-rest-path-other \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"nope"}]}]}' \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"nope"}]}]}'
  step viewer_a "$VIEWER_A" ti-bulk-rest-viewer \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"nope"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"load","note":"nope"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-missing-specific \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","map_index":5,"new_state":"failed"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","map_index":5,"new_state":"failed"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-missing-specific-skip \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","map_index":5,"new_state":"failed"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","map_index":5,"new_state":"failed"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-missing-all \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","note":"x"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","note":"x"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-missing-all-skip \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","note":"x"}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"missing","note":"x"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-path-missing-dag \
    PATCH /api/v2/dags/missing/dagRuns/r/taskInstances '{"actions":[{"action":"update","entities":[{"task_id":"t","note":"x"}]}]}' \
    PATCH /api/v2/dags/missing/dagRuns/r/taskInstances '{"actions":[{"action":"update","entities":[{"task_id":"t","note":"x"}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-wildcard-string \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"delete","entities":["nope"]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"delete","entities":["nope"]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-string-missing \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"delete","entities":["nope"]}]}' \
    PATCH "$H/dagRuns/$RUN_H/taskInstances" '{"actions":[{"action":"delete","entities":["nope"]}]}'
  step team_a_op "$TEAM_A" ti-bulk-rest-mark-mask \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report","new_state":"failed"}],"update_mask":["new_state"]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report","new_state":"failed"}],"update_mask":["new_state"]}]}'

  # ---------------------------------------------------------------------------------------
  # UI bulk task instances through the bridge
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" ti-bulk-ui-update-own \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","note":"bulk ti note"}]}]}' \
    POST "$U/task_instances/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","id":"20000000-0000-4000-8000-000000000001","map_index":null,"region_id":null,"region_index":null,"new_state":null,"note":"bulk ti note","include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":null}}'
  step team_b_op "$TEAM_B" ti-bulk-ui-update-mapped \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":1,"note":"mapped bulk"}]}]}' \
    POST "$U/task_instances/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","id":"20000000-0000-4000-8000-000000000032","map_index":1,"region_id":null,"region_index":null,"new_state":null,"note":"mapped bulk","include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":null}}'
  step team_a_op "$TEAM_A" ti-bulk-ui-mark-mask \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report","new_state":"success"}],"update_mask":["new_state"]}]}' \
    POST "$U/task_instances/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report","id":"20000000-0000-4000-8000-000000000005","map_index":null,"region_id":null,"region_index":null,"new_state":"success","note":null,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":["new_state"]}}'
  step team_a_op "$TEAM_A" ti-bulk-ui-update-other \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","note":"nope"}]}]}' \
    POST "$U/task_instances/bulk" '{"request":{"action":"update","entities":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00","task_id":"prepare","id":"20000000-0000-4000-8000-000000000006","map_index":null,"region_id":null,"region_index":null,"new_state":null,"note":"nope","include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":null}}'
  step team_b_op "$TEAM_B" ti-bulk-rest-delete-mapped \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":2}]}]}' \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":2}]}]}'
  step team_a_op "$TEAM_A" ti-bulk-ui-delete-own \
    PATCH /api/v2/dags/~/dagRuns/~/taskInstances '{"actions":[{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report"}]}]}' \
    POST "$U/task_instances/bulk" '{"request":{"action":"delete","entities":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"report","id":"20000000-0000-4000-8000-000000000005","map_index":null,"region_id":null,"region_index":null,"new_state":null,"note":null,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}],"update_mask":null}}'

  # ---------------------------------------------------------------------------------------
  # REST bulk variables
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" vars-bulk-create-own \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_a","value":"v1","description":"d","team_name":"team_a"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_a","value":"v1","description":"d","team_name":"team_a"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-create-mixed-denied \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_mixed_ok","value":"x","team_name":"team_a"},{"key":"bulk_var_mixed_bad","value":"x","team_name":"team_b"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_mixed_ok","value":"x","team_name":"team_a"},{"key":"bulk_var_mixed_bad","value":"x","team_name":"team_b"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-create-mixed-ok-missing \
    GET /api/v2/variables/bulk_var_mixed_ok - \
    GET /api/v2/variables/bulk_var_mixed_ok -
  step team_a_op "$TEAM_A" vars-bulk-create-other-team \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_no","value":"x","team_name":"team_b"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_no","value":"x","team_name":"team_b"}]}]}'
  step viewer_a "$VIEWER_A" vars-bulk-create-viewer \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_v","value":"x"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_v","value":"x"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-create-existing-fail \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"ui_parity_greeting","value":"x","team_name":"team_a"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"ui_parity_greeting","value":"x","team_name":"team_a"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-create-existing-other-fail \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"ui_parity_thresholds","value":"x"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"ui_parity_thresholds","value":"x"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-overwrite-other \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"ui_parity_thresholds","value":"over"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"ui_parity_thresholds","value":"over"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-overwrite-own \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"ui_parity_greeting","value":"updated via bulk"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"ui_parity_greeting","value":"updated via bulk"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-create-skip \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"ui_parity_greeting","value":"ignored"},{"key":"bulk_var_skip","value":"s"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"ui_parity_greeting","value":"ignored"},{"key":"bulk_var_skip","value":"s"}]}]}'
  step op_none "$OP_NONE" vars-bulk-create-global \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_global","value":"g"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"create","entities":[{"key":"bulk_var_global","value":"g"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-own \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v2","description":"d2","team_name":"team_a"}],"update_mask":["value","description","team_name"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v2","description":"d2","team_name":"team_a"}],"update_mask":["value","description","team_name"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-mask-excludes-team \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v3","team_name":"team_b"}],"update_mask":["value"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v3","team_name":"team_b"}],"update_mask":["value"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-other-existing \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"ui_parity_thresholds","value":"x"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"ui_parity_thresholds","value":"x"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-missing-fail \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"missing_bulk_var","value":"x"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"missing_bulk_var","value":"x"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-missing-skip \
    PATCH /api/v2/variables '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"key":"missing_bulk_var","value":"x"}]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"key":"missing_bulk_var","value":"x"}]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-immutable-mask \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"x"}],"update_mask":["key"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"x"}],"update_mask":["key"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-update-mask-value-only \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v4","description":"ignored"}],"update_mask":["value"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"update","entities":[{"key":"bulk_var_a","value":"v4","description":"ignored"}],"update_mask":["value"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-delete-own \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["bulk_var_a"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["bulk_var_a"]}]}'
  step team_b_op "$TEAM_B" vars-bulk-delete-other \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["ui_parity_greeting"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["ui_parity_greeting"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-delete-missing-fail \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["missing_del"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["missing_del"]}]}'
  step team_a_op "$TEAM_A" vars-bulk-delete-missing-skip \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_del"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_del"]}]}'
  step op_none "$OP_NONE" vars-bulk-delete-global \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["bulk_var_global"]}]}' \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","entities":["bulk_var_global"]}]}'
  # UI variables bulk through the bridge.
  step team_a_op "$TEAM_A" vars-bulk-ui-create-skip \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"ui_parity_greeting","value":"ignored"},{"key":"bulk_ui_var","value":{"b":2}}]}]}' \
    PATCH "$U/variables/bulk" '{"body":{"actions":[{"action":"create","action_on_existence":"skip","entities":[{"key":"ui_parity_greeting","value":"ignored"},{"key":"bulk_ui_var","value":{"b":2}}]}]}}'
  step team_a_op "$TEAM_A" vars-bulk-ui-overwrite-own \
    PATCH /api/v2/variables '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"bulk_ui_var","value":"overwritten","description":"ui"}]}]}' \
    PATCH "$U/variables/bulk" '{"body":{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"key":"bulk_ui_var","value":"overwritten","description":"ui"}]}]}}'
  step team_a_op "$TEAM_A" vars-bulk-ui-delete-own \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["bulk_ui_var"]}]}' \
    PATCH "$U/variables/bulk" '{"body":{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["bulk_ui_var"]}]}}'
  step team_a_op "$TEAM_A" vars-bulk-ui-delete-missing \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["missing_ui_var"]}]}' \
    PATCH "$U/variables/bulk" '{"body":{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["missing_ui_var"]}]}}'
  step team_a_op "$TEAM_A" vars-bulk-ui-delete-other \
    PATCH /api/v2/variables '{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["ui_parity_thresholds"]}]}' \
    PATCH "$U/variables/bulk" '{"body":{"actions":[{"action":"delete","action_on_non_existence":"fail","entities":["ui_parity_thresholds"]}]}}'

  # ---------------------------------------------------------------------------------------
  # REST bulk connections
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" conn-bulk-create-own \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_a","conn_type":"http","description":"A","host":"a.invalid","password":"secret","extra":"{\"path\":\"/\"}","team_name":"team_a"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_a","conn_type":"http","description":"A","host":"a.invalid","password":"secret","extra":"{\"path\":\"/\"}","team_name":"team_a"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-create-other-team \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_no","conn_type":"http","team_name":"team_b"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_no","conn_type":"http","team_name":"team_b"}]}]}'
  step viewer_a "$VIEWER_A" conn-bulk-create-viewer \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_v","conn_type":"http"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"bulk_conn_v","conn_type":"http"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-create-existing-fail \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"ui_parity_http","conn_type":"http"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","entities":[{"connection_id":"ui_parity_http","conn_type":"http"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-overwrite-other \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_postgres","conn_type":"http","host":"x.invalid"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_postgres","conn_type":"http","host":"x.invalid"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-overwrite-own \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":"Over","host":"overwritten.invalid"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":"Over","host":"overwritten.invalid"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-overwrite-own-secrets \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_http","conn_type":"http","password":"newpw","extra":"{\"a\": 1}"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"connection_id":"ui_parity_http","conn_type":"http","password":"newpw","extra":"{\"a\": 1}"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-update-own \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":"UPDATED","host":"upd.invalid","password":"***","extra":"{\"path\":\"/new\",\"secret\":\"***\"}"}],"update_mask":["host"]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":"UPDATED","host":"upd.invalid","password":"***","extra":"{\"path\":\"/new\",\"secret\":\"***\"}"}],"update_mask":["host"]}]}'
  step team_a_op "$TEAM_A" conn-bulk-update-mixed-denied \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","host":"mixed.invalid"},{"connection_id":"ui_parity_postgres","conn_type":"http","host":"mixed2.invalid"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","host":"mixed.invalid"},{"connection_id":"ui_parity_postgres","conn_type":"http","host":"mixed2.invalid"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-update-clear \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":null,"host":null,"extra":null}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_http","conn_type":"http","description":null,"host":null,"extra":null}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-update-other \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_postgres","conn_type":"http","host":"x.invalid"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"ui_parity_postgres","conn_type":"http","host":"x.invalid"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-update-missing-fail \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"missing_conn","conn_type":"http"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","entities":[{"connection_id":"missing_conn","conn_type":"http"}]}]}'
  step team_b_op "$TEAM_B" conn-bulk-update-missing-skip \
    PATCH /api/v2/connections '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"connection_id":"missing_conn","conn_type":"http"}]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"connection_id":"missing_conn","conn_type":"http"}]}]}'
  step team_a_op "$TEAM_A" conn-bulk-ui-delete-own \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["bulk_conn_a"]}]}' \
    POST "$U/connections/bulk_delete" '{"body":{"connection_ids":["bulk_conn_a"]}}'
  step team_a_op "$TEAM_A" conn-bulk-ui-delete-missing \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["missing_conn_ui"]}]}' \
    POST "$U/connections/bulk_delete" '{"body":{"connection_ids":["missing_conn_ui"]}}'
  step team_a_op "$TEAM_A" conn-bulk-ui-delete-other \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["ui_parity_postgres"]}]}' \
    POST "$U/connections/bulk_delete" '{"body":{"connection_ids":["ui_parity_postgres"]}}'
  step team_b_op "$TEAM_B" conn-bulk-delete-own \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["ui_parity_postgres"]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["ui_parity_postgres"]}]}'
  step team_a_op "$TEAM_A" conn-bulk-delete-missing-fail \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["missing_conn"]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["missing_conn"]}]}'
  step team_a_op "$TEAM_A" conn-bulk-delete-missing-skip \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_conn"]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_conn"]}]}'
  step op_none "$OP_NONE" conn-bulk-delete-global \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["tw_global_conn"]}]}' \
    PATCH /api/v2/connections '{"actions":[{"action":"delete","entities":["tw_global_conn"]}]}'

  # ---------------------------------------------------------------------------------------
  # REST bulk pools
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" pools-bulk-create-own \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_a","slots":2,"description":"A","include_deferred":false,"team_name":"team_a"}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_a","slots":2,"description":"A","include_deferred":false,"team_name":"team_a"}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-create-other-team \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_no","slots":2,"include_deferred":false,"team_name":"team_b"}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_no","slots":2,"include_deferred":false,"team_name":"team_b"}]}]}'
  step viewer_a "$VIEWER_A" pools-bulk-create-viewer \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_v","slots":2,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_v","slots":2,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-create-existing-fail \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"ui_parity_pool","slots":2,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"ui_parity_pool","slots":2,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-overwrite-own \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"bulk_pool_a","slots":3}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"bulk_pool_a","slots":3}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-overwrite-other \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"ui_parity_team_b_pool","slots":3,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"ui_parity_team_b_pool","slots":3,"include_deferred":false}]}]}'
  step team_b_op "$TEAM_B" pools-bulk-overwrite-own-b \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"ui_parity_team_b_pool","slots":6}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","action_on_existence":"overwrite","entities":[{"name":"ui_parity_team_b_pool","slots":6}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-own \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":4,"description":"A2","include_deferred":true,"team_name":"team_a"}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":4,"description":"A2","include_deferred":true,"team_name":"team_a"}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-mask \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":5,"description":"ignored","include_deferred":false}],"update_mask":["slots"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":5,"description":"ignored","include_deferred":false}],"update_mask":["slots"]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-missing-include \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":7}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":7}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-missing-fail \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"missing_bulk_pool","slots":2,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"missing_bulk_pool","slots":2,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-missing-skip \
    PATCH /api/v2/pools '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"name":"missing_bulk_pool","slots":2,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[{"name":"missing_bulk_pool","slots":2,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-other \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"ui_parity_team_b_pool","slots":2,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"ui_parity_team_b_pool","slots":2,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-update-default \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"default_pool","slots":9,"include_deferred":false}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"default_pool","slots":9,"include_deferred":false}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-create-mixed-denied \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_mixed_ok","slots":1,"include_deferred":false},{"name":"bulk_pool_mixed_bad","slots":1,"include_deferred":false,"team_name":"team_b"}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"create","entities":[{"name":"bulk_pool_mixed_ok","slots":1,"include_deferred":false},{"name":"bulk_pool_mixed_bad","slots":1,"include_deferred":false,"team_name":"team_b"}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-create-mixed-ok-missing \
    GET /api/v2/pools/bulk_pool_mixed_ok - \
    GET /api/v2/pools/bulk_pool_mixed_ok -
  step team_a_op "$TEAM_A" pools-bulk-update-clear \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":6,"description":null,"include_deferred":false,"team_name":null}]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"update","entities":[{"name":"bulk_pool_a","slots":6,"description":null,"include_deferred":false,"team_name":null}]}]}'
  step team_a_op "$TEAM_A" pools-bulk-delete-own \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["bulk_pool_a"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["bulk_pool_a"]}]}'
  step team_a_op "$TEAM_A" pools-bulk-delete-missing-fail \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["missing_bulk_pool"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["missing_bulk_pool"]}]}'
  step team_a_op "$TEAM_A" pools-bulk-delete-missing-skip \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_bulk_pool"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_bulk_pool"]}]}'
  step team_a_op "$TEAM_A" pools-bulk-delete-other \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["ui_parity_team_b_pool"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["ui_parity_team_b_pool"]}]}'
  step team_a_op "$TEAM_A" pools-bulk-delete-default \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["default_pool"]}]}' \
    PATCH /api/v2/pools '{"actions":[{"action":"delete","entities":["default_pool"]}]}'

  # ---------------------------------------------------------------------------------------
  # Clears through the UI bridge
  # ---------------------------------------------------------------------------------------
  step team_a_op "$TEAM_A" clear-ui-dagruns-dry \
    POST /api/v2/dags/~/clearDagRuns '{"dag_runs":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00"}],"dry_run":true,"only_failed":false,"only_new":false,"note":null,"run_on_latest_version":null}' \
    POST "$U/dag_runs/clear" '{"request":{"dag_runs":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00"}],"dry_run":true,"only_failed":false,"only_new":false,"note":null,"run_on_latest_version":null}}'
  step team_b_op "$TEAM_B" clear-ui-dagruns-dry-only-failed \
    POST /api/v2/dags/~/clearDagRuns '{"dag_runs":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00"}],"dry_run":true,"only_failed":true,"only_new":false,"note":null,"run_on_latest_version":null}' \
    POST "$U/dag_runs/clear" '{"request":{"dag_runs":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00"}],"dry_run":true,"only_failed":true,"only_new":false,"note":null,"run_on_latest_version":null}}'
  step team_a_op "$TEAM_A" clear-ui-dagruns-other \
    POST /api/v2/dags/~/clearDagRuns '{"dag_runs":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00"}],"dry_run":false,"only_failed":false,"only_new":false,"note":null,"run_on_latest_version":null}' \
    POST "$U/dag_runs/clear" '{"request":{"dag_runs":[{"dag_id":"ui_parity_failed","dag_run_id":"scheduled__2026-01-15T05:00:00+00:00"}],"dry_run":false,"only_failed":false,"only_new":false,"note":null,"run_on_latest_version":null}}'
  step team_a_op "$TEAM_A" clear-ui-ti-dry \
    POST "$H/clearTaskInstances" '{"dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_ids":["extract","transform_a"],"dry_run":true,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}' \
    POST "$U/task_instances/clear" '{"request":{"task_instances":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"region_id":null,"region_index":null},{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"transform_a","map_index":-1,"region_id":null,"region_index":null}],"dry_run":true,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false,"prevent_running_task":false,"note":null}}'
  step team_b_op "$TEAM_B" clear-ui-ti-other \
    POST "$H/clearTaskInstances" '{"dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_ids":["extract"],"dry_run":true,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}' \
    POST "$U/task_instances/clear" '{"request":{"task_instances":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"region_id":null,"region_index":null}],"dry_run":true,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false,"prevent_running_task":false,"note":null}}'
  step viewer_a "$VIEWER_A" clear-ui-ti-viewer \
    POST "$H/clearTaskInstances" '{"dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_ids":["extract"],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}' \
    POST "$U/task_instances/clear" '{"request":{"task_instances":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"region_id":null,"region_index":null}],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false,"prevent_running_task":false,"note":null}}'
  step team_a_op "$TEAM_A" clear-ui-ti-real \
    POST "$H/clearTaskInstances" '{"dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_ids":["transform_a"],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}' \
    POST "$U/task_instances/clear" '{"request":{"task_instances":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"transform_a","map_index":-1,"region_id":null,"region_index":null}],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false,"prevent_running_task":false,"note":null}}'
  step_ti_clear_multi clear-ui-ti-multi "$TEAM_A" \
    '{"request":{"task_instances":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"region_id":null,"region_index":null},{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","task_id":"state_skipped","map_index":-1,"region_id":null,"region_index":null}],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false,"prevent_running_task":false,"note":null}}' \
    '{"dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_ids":["extract"],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}' \
    '{"dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","task_ids":["state_skipped"],"dry_run":false,"only_failed":false,"include_upstream":false,"include_downstream":false,"include_future":false,"include_past":false}'
  step team_a_op "$TEAM_A" clear-ui-dagruns-real-multi \
    POST /api/v2/dags/~/clearDagRuns '{"dag_runs":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00"},{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00"}],"dry_run":false,"only_failed":false,"only_new":false,"note":"cleared bulk","run_on_latest_version":null}' \
    POST "$U/dag_runs/clear" '{"request":{"dag_runs":[{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00"},{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00"}],"dry_run":false,"only_failed":false,"only_new":false,"note":"cleared bulk","run_on_latest_version":null}}'

  dump_db "$2"
}


: > "$TMP/fallback"
SIDE=ref run_sequence "$REF" airflow_ref > "$TMP/ref.out"
SIDE=ui run_sequence "$RUST" airflow_rust > "$TMP/rust.out"
if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware UI writes to the original:" >&2
  cat "$TMP/fallback" >&2
  exit 1
fi
diff -u "$TMP/ref.out" "$TMP/rust.out"

# Non-regression: without multi_team the Dioxus server functions stay in-process (Dioxus status
# 200 and a JSON object, not the bridged REST 201), and the new REST prerequisites proxy.
NM_URL="http://localhost:$RUST_NM_PORT"
stop_front
NM_ENV=()
for entry in "${settle[@]}"; do
  case "$entry" in
    AIRFLOW__CORE__MULTI_TEAM=True) ;;
    *) NM_ENV+=("$entry") ;;
  esac
done
: > "$TMP/fallback-nm"
env "${NM_ENV[@]}" PORT="$RUST_NM_PORT" \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow_rust" \
  RUST_FALLBACK_LOG="$TMP/fallback-nm" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front-nm.log" 2>&1 &
FRONT=$!
wait_for "$NM_URL"
nm_pool="$(curl -sS -o "$TMP/nm-body" -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"body":{"name":"ui_nonmt_pool","slots":2,"description":"nm","include_deferred":false,"team_name":null}}' \
  "$NM_URL/ui/api/pools")"
[ "$nm_pool" = "200" ] || { echo "non-multi-team UI write status=$nm_pool body=$(cat "$TMP/nm-body")" >&2; exit 1; }
python3 - "$TMP/nm-body" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
assert body["name"] == "ui_nonmt_pool" and body["slots"] == 2, body
PY
nm_delete="$(curl -sS -o "$TMP/nm-del" -w '%{http_code}' -X DELETE \
  -H "Authorization: Bearer $ADMIN" "$NM_URL/api/v2/dags/does_not_exist")"
[ "$nm_delete" = "404" ] || { echo "non-multi-team DELETE dag status=$nm_delete" >&2; exit 1; }
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team DELETE dag must stay native" >&2; exit 1; }
[ "$(psql_db airflow_rust "select count(*) from slot_pool where pool='ui_nonmt_pool'")" = "1" ] ||
  { echo "non-multi-team UI write did not use the Dioxus path" >&2; exit 1; }
nm_mat="$(curl -sS -o "$TMP/nm-mat" -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' -d '{}' \
  "$NM_URL/ui/api/assets/materialize?asset_id=920001")"
[ "$nm_mat" = "200" ] || { echo "non-multi-team materialize status=$nm_mat body=$(cat "$TMP/nm-mat")" >&2; exit 1; }
python3 - "$TMP/nm-mat" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
assert isinstance(body, str) and json.loads(body)["dag_id"] == "ui_parity_healthy"
PY
nm_event="$(curl -sS -o "$TMP/nm-event" -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"body":{"asset_id":920005,"extra":{"nm":1}}}' "$NM_URL/ui/api/assets/events")"
[ "$nm_event" = "200" ] || { echo "non-multi-team asset event status=$nm_event body=$(cat "$TMP/nm-event")" >&2; exit 1; }
python3 - "$TMP/nm-event" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
assert body["name"] is None and body["uri"] is None and body["group"] is None, body
PY


: > "$TMP/fallback-nm"
nm_vars="$(curl -sS -o "$TMP/nm-vars" -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"body":{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_nonmt_ui"]}]}}' \
  "$NM_URL/ui/api/variables/bulk")"
[ "$nm_vars" = "200" ] || { echo "non-multi-team UI variables bulk status=$nm_vars body=$(cat "$TMP/nm-vars")" >&2; exit 1; }
python3 - "$TMP/nm-vars" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
assert body == {"create": None, "update": None, "delete": {"success": [], "errors": []}}, body
PY
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team UI variables bulk must stay in-process" >&2; exit 1; }
: > "$TMP/fallback-nm"
nm_bulk_rest="$(curl -sS -o "$TMP/nm-bulk-rest" -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"actions":[{"action":"delete","action_on_non_existence":"skip","entities":["missing_nonmt_rest"]}]}' \
  "$NM_URL/api/v2/variables")"
[ "$nm_bulk_rest" = "200" ] || { echo "non-multi-team REST bulk variables status=$nm_bulk_rest body=$(cat "$TMP/nm-bulk-rest")" >&2; exit 1; }
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team bulk REST must stay native" >&2; exit 1; }
nm_pool_bulk="$(curl -sS -o "$TMP/nm-pool-bulk" -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"actions":[{"action":"create","entities":[{"name":"nm_bulk_pool","slots":2,"description":"nm","include_deferred":false}]},{"action":"update","entities":[{"name":"nm_bulk_pool","slots":4,"description":"nm2","include_deferred":true}]},{"action":"delete","entities":["nm_bulk_pool"]}]}' \
  "$NM_URL/api/v2/pools")"
[ "$nm_pool_bulk" = "200" ] || { echo "non-multi-team REST bulk pools status=$nm_pool_bulk body=$(cat "$TMP/nm-pool-bulk")" >&2; exit 1; }
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team bulk pools must stay native" >&2; exit 1; }
nm_var_bulk="$(curl -sS -o "$TMP/nm-var-bulk" -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"actions":[{"action":"create","entities":[{"key":"nm_bulk_var","value":"nm secret","description":"nm"}]},{"action":"delete","entities":["nm_bulk_var"]}]}' \
  "$NM_URL/api/v2/variables")"
[ "$nm_var_bulk" = "200" ] || { echo "non-multi-team REST bulk variables write status=$nm_var_bulk body=$(cat "$TMP/nm-var-bulk")" >&2; exit 1; }
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team bulk variables must stay native" >&2; exit 1; }
nm_conn_bulk="$(curl -sS -o "$TMP/nm-conn-bulk" -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"actions":[{"action":"create","entities":[{"connection_id":"nm_bulk_conn","conn_type":"http","password":"nm-secret","extra":"{\"a\":1}"}]},{"action":"delete","entities":["nm_bulk_conn"]}]}' \
  "$NM_URL/api/v2/connections")"
[ "$nm_conn_bulk" = "200" ] || { echo "non-multi-team REST bulk connections status=$nm_conn_bulk body=$(cat "$TMP/nm-conn-bulk")" >&2; exit 1; }
[ ! -s "$TMP/fallback-nm" ] || { echo "non-multi-team bulk connections must stay native" >&2; exit 1; }

# Non-regression: FAB + multi_team hides /ui/api server functions and proxies the new REST
# prerequisites to the original, exactly as before the bridge existed.
FAB_URL="http://localhost:$RUST_FAB_PORT"
stop_front
env "${settle[@]}" PORT="$RUST_FAB_PORT" \
  AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow_rust" \
  RUST_FALLBACK_LOG="$TMP/fallback-fab" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front-fab.log" 2>&1 &
FRONT=$!
wait_for "$FAB_URL"
: > "$TMP/fallback-fab"
fab_ui="$(curl -sS -o "$TMP/fab-ui" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
  -d '{"body":{"name":"fab_pool","slots":1}}' "$FAB_URL/ui/api/pools")"
[ "$fab_ui" = "404" ] || { echo "FAB+multi_team UI write status=$fab_ui body=$(cat "$TMP/fab-ui")" >&2; exit 1; }
[ ! -s "$TMP/fallback-fab" ] || { echo "FAB+multi_team /ui/api must stay hidden, not proxied" >&2; exit 1; }
fab_rest="$(curl -sS -o "$TMP/fab-rest" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
  -d '{"asset_id":920005}' "$FAB_URL/api/v2/assets/events")"
[ "$fab_rest" = "401" ] || { echo "FAB+multi_team REST asset event status=$fab_rest" >&2; exit 1; }
[ -s "$TMP/fallback-fab" ] || { echo "expected FAB+multi_team new REST route to proxy" >&2; exit 1; }


: > "$TMP/fallback-fab"
fab_bulk_ui="$(curl -sS -o "$TMP/fab-bulk-ui" -w '%{http_code}' -X PATCH -H 'Content-Type: application/json' \
  -d '{"body":{"actions":[{"action":"delete","entities":["x"]}]}}' "$FAB_URL/ui/api/variables/bulk")"
[ "$fab_bulk_ui" = "404" ] || { echo "FAB+multi_team UI variables bulk status=$fab_bulk_ui" >&2; exit 1; }
[ ! -s "$TMP/fallback-fab" ] || { echo "FAB+multi_team bulk /ui/api must stay hidden" >&2; exit 1; }
fab_bulk_rest="$(curl -sS -o "$TMP/fab-bulk-rest" -w '%{http_code}' -X PATCH -H 'Content-Type: application/json' \
  -d '{"actions":[]}' "$FAB_URL/api/v2/variables")"
[ "$fab_bulk_rest" = "401" ] || { echo "FAB+multi_team REST bulk variables status=$fab_bulk_rest" >&2; exit 1; }
# No native answer knows FAB's teams, so the gate proxies every data route.
[ -s "$TMP/fallback-fab" ] || { echo "expected FAB+multi_team bulk REST variables to proxy" >&2; exit 1; }

echo "teams-writes-bulk: $(grep -c '^###' "$TMP/ref.out") calls match 3.4.1, 0 fallbacks; non-multi-team and FAB+multi_team checks passed"
