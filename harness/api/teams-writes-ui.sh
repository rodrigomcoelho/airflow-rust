#!/usr/bin/env bash
# Multi-team Rust UI writes: the 35 single-resource `/ui/api/*` Dioxus server functions, bridged
# in-process to their native REST routes, must produce the same status/body, team gate, validation
# and database/audit rows as Airflow 3.4.1's corresponding REST calls for SimpleAuthManager callers
# in two teams, a Viewer and a team-less Op. Also covers the new REST prerequisites (DAG delete,
# Task Instance delete, asset events) and non-regression of non-multi-team and FAB + multi_team.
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

NET=airflow-teams-writes-ui
PG_PORT="${TEAMS_WRITES_UI_PG_PORT:-19030}"
REF_PORT="${TEAMS_WRITES_UI_REF_PORT:-19028}"
RUST_PORT="${TEAMS_WRITES_UI_RUST_PORT:-19029}"
RUST_NM_PORT="${TEAMS_WRITES_UI_NM_PORT:-19031}"
RUST_FAB_PORT="${TEAMS_WRITES_UI_FAB_PORT:-19032}"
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
  "AIRFLOW__API__SECRET_KEY=teams-writes-ui-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-writes-ui-harness-secret-teams-writes-ui-harness-secret-1234"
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

PARSE_TOKEN="$(docker exec "$NET-api" python3 -c 'import sys; from itsdangerous import URLSafeSerializer; print(URLSafeSerializer(sys.argv[1]).dumps({"bundle_name": sys.argv[2], "relative_fileloc": sys.argv[3]}))' teams-writes-ui-harness ui_parity ui_parity_healthy.py)"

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

run_sequence() {
  local H=/api/v2/dags/ui_parity_healthy F=/api/v2/dags/ui_parity_failed
  local S=/api/v2/dags/ui_parity_states M=/api/v2/dags/ui_parity_mapped
  local U=/ui/api

  # Dag patches, favorites, trigger and parse through the Dioxus routes.
  step team_a_op "$TEAM_A" patch-dag-ui-own \
    PATCH "$H" '{"is_paused":true,"scheduling_state":null}' \
    PATCH "$U/dags?dag_id=ui_parity_healthy" '{"body":{"is_paused":true,"scheduling_state":null}}'
  step team_a_op "$TEAM_A" patch-detail-ui-own \
    PATCH "$H" '{"is_paused":false,"scheduling_state":null}' \
    PATCH "$U/detail/dag/ui_parity_healthy" '{"body":{"is_paused":false,"scheduling_state":null}}'
  step team_b_op "$TEAM_B" patch-dag-ui-other \
    PATCH "$H" '{"is_paused":true,"scheduling_state":null}' \
    PATCH "$U/dags?dag_id=ui_parity_healthy" '{"body":{"is_paused":true,"scheduling_state":null}}'
  step viewer_a "$VIEWER_A" patch-dag-ui-viewer \
    PATCH "$H" '{"is_paused":true,"scheduling_state":null}' \
    PATCH "$U/dags?dag_id=ui_parity_healthy" '{"body":{"is_paused":true,"scheduling_state":null}}'
  step team_a_op "$TEAM_A" favorite-ui-own \
    POST "$H/favorite" - \
    POST "$U/dags/favorite?dag_id=ui_parity_healthy" -
  step team_a_op "$TEAM_A" unfavorite-ui-own \
    POST "$H/unfavorite" - \
    POST "$U/dags/unfavorite?dag_id=ui_parity_healthy" -
  step team_b_op "$TEAM_B" favorite-ui-other \
    POST "$H/favorite" - \
    POST "$U/dags/favorite?dag_id=ui_parity_healthy" -
  step team_a_op "$TEAM_A" trigger-ui-own \
    POST "$H/dagRuns" '{"dag_run_id":"tw_ui_run_a","logical_date":"2026-01-17T06:00:00Z"}' \
    POST "$U/dags/dag_runs?dag_id=ui_parity_healthy" '{"body":{"dag_run_id":"tw_ui_run_a","logical_date":"2026-01-17T06:00:00Z"}}' ui
  step team_b_op "$TEAM_B" trigger-detail-ui-own \
    POST "$F/dagRuns" '{"dag_run_id":"tw_ui_run_b","logical_date":"2026-01-17T05:00:00Z"}' \
    POST "$U/detail/dag/ui_parity_failed/runs" '{"body":{"dag_run_id":"tw_ui_run_b","logical_date":"2026-01-17T05:00:00Z"}}' ui
  step team_b_op "$TEAM_B" trigger-ui-other \
    POST "$H/dagRuns" '{"dag_run_id":"tw_ui_no","logical_date":"2026-01-17T06:00:00Z"}' \
    POST "$U/dags/dag_runs?dag_id=ui_parity_healthy" '{"body":{"dag_run_id":"tw_ui_no","logical_date":"2026-01-17T06:00:00Z"}}' ui
  step team_a_op "$TEAM_A" parse-ui-own \
    PUT "/api/v2/parseDagFile/$PARSE_TOKEN" - \
    POST "$U/dags/parse?file_token=$PARSE_TOKEN" -
  step viewer_a "$VIEWER_A" parse-ui-viewer \
    PUT "/api/v2/parseDagFile/$PARSE_TOKEN" - \
    POST "$U/dags/parse?file_token=$PARSE_TOKEN" -

  # Dag Run and Task Instance patches (including mapped query), HITL response.
  step team_a_op "$TEAM_A" patch-dag-run-ui-own \
    PATCH "$H/dagRuns/tw_ui_run_a" '{"state":"failed","note":"ui run note"}' \
    POST "$U/dag_runs/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"tw_ui_run_a","state":"failed","note":"ui run note"}}'
  step team_a_op "$TEAM_A" patch-dag-run-ui-note \
    PATCH "$H/dagRuns/tw_ui_run_a" '{"note":"only note"}' \
    POST "$U/dag_runs/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"tw_ui_run_a","state":null,"note":"only note"}}'
  step team_b_op "$TEAM_B" patch-dag-run-ui-other \
    PATCH "$H/dagRuns/tw_ui_run_a" '{"note":"nope"}' \
    POST "$U/dag_runs/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"tw_ui_run_a","state":null,"note":"nope"}}'
  step team_a_op "$TEAM_A" patch-dag-run-ui-missing \
    PATCH "$H/dagRuns/missing_run" '{"note":"x"}' \
    POST "$U/dag_runs/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"missing_run","state":null,"note":"x"}}'
  step team_a_op "$TEAM_A" patch-ti-ui-own \
    PATCH "$H/dagRuns/tw_ui_run_a/taskInstances/extract" '{"new_state":"failed","note":"ti ui note"}' \
    POST "$U/task_instances/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"tw_ui_run_a","task_id":"extract","map_index":-1,"region_id":null,"region_index":null,"state":"failed","note":"ti ui note","include_upstream":false,"include_downstream":false}}'
  step team_b_op "$TEAM_B" patch-ti-ui-other \
    PATCH "$H/dagRuns/tw_ui_run_a/taskInstances/extract" '{"note":"nope"}' \
    POST "$U/task_instances/patch" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"tw_ui_run_a","task_id":"extract","map_index":-1,"region_id":null,"region_index":null,"state":null,"note":"nope","include_upstream":false,"include_downstream":false}}'
  step team_b_op "$TEAM_B" patch-ti-ui-mapped \
    PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task?map_index=1" '{"note":"mapped ui"}' \
    POST "$U/task_instances/patch" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":1,"region_id":null,"region_index":null,"state":null,"note":"mapped ui","include_upstream":false,"include_downstream":false}}'
  step team_a_op "$TEAM_A" patch-ti-ui-mapped-other \
    PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_task?map_index=1" '{"note":"nope"}' \
    POST "$U/task_instances/patch" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":1,"region_id":null,"region_index":null,"state":null,"note":"nope","include_upstream":false,"include_downstream":false}}'
  step viewer_a "$VIEWER_A" respond-ui-viewer \
    PATCH "$S/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails" '{"chosen_options":["Approve"],"params_input":{},"request_created_at":null}' \
    POST "$U/required_actions/respond" '{"request":{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","task_id":"state_awaiting_input","map_index":-1,"region_id":null,"region_index":null,"chosen_options":["Approve"],"params_input":{},"request_created_at":null}}'
  step team_a_op "$TEAM_A" respond-ui-own \
    PATCH "$S/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails" '{"chosen_options":["Approve"],"params_input":{},"request_created_at":null}' \
    POST "$U/required_actions/respond" '{"request":{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","task_id":"state_awaiting_input","map_index":-1,"region_id":null,"region_index":null,"chosen_options":["Approve"],"params_input":{},"request_created_at":null}}'
  step team_a_op "$TEAM_A" respond-ui-again \
    PATCH "$S/dagRuns/$RUN_S/taskInstances/state_awaiting_input/-1/hitlDetails" '{"chosen_options":["Reject"],"params_input":{},"request_created_at":null}' \
    POST "$U/required_actions/respond" '{"request":{"dag_id":"ui_parity_states","dag_run_id":"scheduled__2026-01-15T11:00:00+00:00","task_id":"state_awaiting_input","map_index":-1,"region_id":null,"region_index":null,"chosen_options":["Reject"],"params_input":{},"request_created_at":null}}'
  step team_a_op "$TEAM_A" respond-ui-mapped-other \
    PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_hitl/1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=1" '{"chosen_options":["Approve"],"params_input":{"note":"hello"},"request_created_at":null}' \
    POST "$U/required_actions/respond" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_hitl","map_index":1,"region_id":"00000000-0000-0000-0000-000000000000","region_index":1,"chosen_options":["Approve"],"params_input":{"note":"hello"},"request_created_at":null}}'
  step team_b_op "$TEAM_B" respond-ui-mapped-region \
    PATCH "$M/dagRuns/$RUN_M/taskInstances/mapped_hitl/1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=1" '{"chosen_options":["Approve"],"params_input":{"note":"hello"},"request_created_at":null}' \
    POST "$U/required_actions/respond" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_hitl","map_index":1,"region_id":"00000000-0000-0000-0000-000000000000","region_index":1,"chosen_options":["Approve"],"params_input":{"note":"hello"},"request_created_at":null}}'

  # XCom and Task Instance state store.
  step team_a_op "$TEAM_A" xcom-create-ui-own \
    POST "$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries" '{"key":"ui_xcom_a","value":{"n":1},"map_index":-1}' \
    POST "$U/task_instance/xcom/create" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_xcom_a","value":{"n":1}}}'
  step team_a_op "$TEAM_A" xcom-update-ui-own \
    PATCH "$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/ui_xcom_a" '{"value":42,"map_index":-1}' \
    POST "$U/task_instance/xcom/update" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_xcom_a","value":42}}'
  step team_b_op "$TEAM_B" xcom-create-ui-other \
    POST "$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries" '{"key":"ui_xcom_no","value":1,"map_index":-1}' \
    POST "$U/task_instance/xcom/create" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_xcom_no","value":1}}'
  step team_a_op "$TEAM_A" xcom-delete-ui-own \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/ui_xcom_a?map_index=-1" - \
    POST "$U/task_instance/xcom/delete" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_xcom_a"}}'
  step team_b_op "$TEAM_B" xcom-update-ui-other \
    PATCH "$H/dagRuns/$RUN_H/taskInstances/extract/xcomEntries/return_value" '{"value":7,"map_index":-1}' \
    POST "$U/task_instance/xcom/update" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"return_value","value":7}}'
  step team_b_op "$TEAM_B" xcom-mapped-ui \
    POST "$M/dagRuns/$RUN_M/taskInstances/mapped_task/xcomEntries" '{"key":"ui_mapped_xcom","value":true,"map_index":1}' \
    POST "$U/task_instance/xcom/create" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":1,"key":"ui_mapped_xcom","value":true}}'
  step team_b_op "$TEAM_B" xcom-mapped-delete-ui \
    DELETE "$M/dagRuns/$RUN_M/taskInstances/mapped_task/xcomEntries/ui_mapped_xcom?map_index=1" - \
    POST "$U/task_instance/xcom/delete" '{"request":{"dag_id":"ui_parity_mapped","dag_run_id":"scheduled__2026-01-15T07:00:00+00:00","task_id":"mapped_task","map_index":1,"key":"ui_mapped_xcom"}}'
  step team_a_op "$TEAM_A" state-set-ui-own \
    PUT "$H/dagRuns/$RUN_H/taskInstances/extract/state-store/ui_state_k?map_index=-1" '{"value":{"a":1},"expires_at":null}' \
    POST "$U/task_instance/state_store/set" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_state_k","value":{"a":1},"expires_at":null}}'
  step team_b_op "$TEAM_B" state-set-ui-other \
    PUT "$H/dagRuns/$RUN_H/taskInstances/extract/state-store/ui_state_no?map_index=-1" '{"value":1,"expires_at":null}' \
    POST "$U/task_instance/state_store/set" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_state_no","value":1,"expires_at":null}}'
  step team_a_op "$TEAM_A" state-delete-ui-own \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/extract/state-store/ui_state_k?map_index=-1" - \
    POST "$U/task_instance/state_store/delete" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":"ui_state_k"}}'
  step team_a_op "$TEAM_A" state-clear-ui-own \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/extract/state-store?map_index=-1" - \
    POST "$U/task_instance/state_store/delete" '{"request":{"dag_id":"ui_parity_healthy","dag_run_id":"scheduled__2026-01-15T06:00:00+00:00","task_id":"extract","map_index":-1,"key":null}}'

  # Admin resources: pools.
  step team_a_op "$TEAM_A" pool-create-ui-a \
    POST /api/v2/pools '{"name":"ui_a_pool","slots":3,"description":"A pool","include_deferred":false,"team_name":"team_a"}' \
    POST "$U/pools" '{"body":{"name":"ui_a_pool","slots":3,"description":"A pool","include_deferred":false,"team_name":"team_a"}}'
  step team_a_op "$TEAM_A" rest-pool-int-underscore \
    POST /api/v2/pools '{"name":"ui_underscore_pool","slots":"1_0","include_deferred":false}' \
    POST /api/v2/pools '{"name":"ui_underscore_pool","slots":"1_0","include_deferred":false}'
  step team_a_op "$TEAM_A" rest-pool-int-underscore-bad \
    POST /api/v2/pools '{"name":"ui_bad_int_pool","slots":"_10","include_deferred":false}' \
    POST /api/v2/pools '{"name":"ui_bad_int_pool","slots":"_10","include_deferred":false}'
  step op_none "$OP_NONE" pool-create-ui-global \
    POST /api/v2/pools '{"name":"ui_n_pool","slots":2}' \
    POST "$U/pools" '{"body":{"name":"ui_n_pool","slots":2}}'
  step team_a_op "$TEAM_A" pool-create-ui-other \
    POST /api/v2/pools '{"name":"ui_no_pool","slots":1,"team_name":"team_b"}' \
    POST "$U/pools" '{"body":{"name":"ui_no_pool","slots":1,"team_name":"team_b"}}'
  step viewer_a "$VIEWER_A" pool-create-ui-viewer \
    POST /api/v2/pools '{"name":"ui_viewer_pool","slots":1}' \
    POST "$U/pools" '{"body":{"name":"ui_viewer_pool","slots":1}}'
  step team_a_op "$TEAM_A" pool-patch-ui-own \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots&update_mask=description&update_mask=include_deferred" '{"pool":"ui_a_pool","slots":5,"description":"A2","include_deferred":true}' \
    PATCH "$U/pools?pool_name=ui_a_pool" '{"body":{"name":"ui_a_pool","slots":5,"description":"A2","clear_description":false,"include_deferred":true,"team_name":null}}'
  step team_a_op "$TEAM_A" pool-patch-ui-clear \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=description" '{"pool":"ui_a_pool","slots":5,"description":null,"include_deferred":true}' \
    PATCH "$U/pools?pool_name=ui_a_pool" '{"body":{"name":"ui_a_pool","slots":null,"description":null,"clear_description":true,"include_deferred":null,"team_name":null}}'
  step team_a_op "$TEAM_A" pool-patch-ui-default \
    PATCH "/api/v2/pools/default_pool?update_mask=slots&update_mask=include_deferred" '{"pool":"default_pool","slots":200,"include_deferred":true}' \
    PATCH "$U/pools?pool_name=default_pool" '{"body":{"name":"default_pool","slots":200,"description":null,"clear_description":false,"include_deferred":true,"team_name":null}}'
  step team_a_op "$TEAM_A" pool-patch-ui-missing \
    PATCH "/api/v2/pools/missing_pool?update_mask=slots" '{"pool":"missing_pool","slots":1}' \
    PATCH "$U/pools?pool_name=missing_pool" '{"body":{"name":"missing_pool","slots":1,"description":null,"clear_description":false,"include_deferred":null,"team_name":null}}'
  step team_b_op "$TEAM_B" pool-patch-ui-other \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots" '{"pool":"ui_a_pool","slots":9,"include_deferred":true}' \
    PATCH "$U/pools?pool_name=ui_a_pool" '{"body":{"name":"ui_a_pool","slots":9,"description":null,"clear_description":false,"include_deferred":null,"team_name":null}}'
  step team_a_op "$TEAM_A" rest-pool-patch-partial \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots" '{"pool":"ui_a_pool","slots":5}' \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots" '{"pool":"ui_a_pool","slots":5}'
  step team_a_op "$TEAM_A" rest-pool-patch-lax \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots" '{"pool":"ui_a_pool","slots":"5","include_deferred":"true"}' \
    PATCH "/api/v2/pools/ui_a_pool?update_mask=slots" '{"pool":"ui_a_pool","slots":"5","include_deferred":"true"}'
  step team_a_op "$TEAM_A" rest-pool-invalid-mixed \
    POST /api/v2/pools '{"name":" ","slots":"x","include_deferred":"maybe","team_name":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","zzz":1}' \
    POST /api/v2/pools '{"name":" ","slots":"x","include_deferred":"maybe","team_name":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","zzz":1}'
  step team_a_op "$TEAM_A" pool-delete-ui-own \
    DELETE /api/v2/pools/ui_a_pool - \
    DELETE "$U/pools?pool_name=ui_a_pool" -
  step team_a_op "$TEAM_A" pool-delete-ui-again \
    DELETE /api/v2/pools/ui_a_pool - \
    DELETE "$U/pools?pool_name=ui_a_pool" -
  step team_a_op "$TEAM_A" pool-delete-ui-default \
    DELETE /api/v2/pools/default_pool - \
    DELETE "$U/pools?pool_name=default_pool" -
  step op_none "$OP_NONE" pool-delete-ui-global \
    DELETE /api/v2/pools/ui_n_pool - \
    DELETE "$U/pools?pool_name=ui_n_pool" -

  # Admin resources: variables.
  step team_a_op "$TEAM_A" var-create-ui-a \
    POST /api/v2/variables '{"key":"ui_a_var","value":"v1","description":"A var","team_name":"team_a"}' \
    POST "$U/variables" '{"body":{"key":"ui_a_var","value":"v1","description":"A var","team_name":"team_a"}}'
  step team_a_op "$TEAM_A" var-create-ui-json \
    POST /api/v2/variables '{"key":"ui_a_json","value":{"b":2},"description":null,"team_name":"team_a"}' \
    POST "$U/variables" '{"body":{"key":"ui_a_json","value":{"b":2},"description":null,"team_name":"team_a"}}'
  step op_none "$OP_NONE" var-create-ui-global \
    POST /api/v2/variables '{"key":"ui_n_var","value":"n"}' \
    POST "$U/variables" '{"body":{"key":"ui_n_var","value":"n"}}'
  step team_a_op "$TEAM_A" var-create-ui-other \
    POST /api/v2/variables '{"key":"ui_no_var","value":"x","team_name":"team_b"}' \
    POST "$U/variables" '{"body":{"key":"ui_no_var","value":"x","team_name":"team_b"}}'
  step viewer_a "$VIEWER_A" var-create-ui-bad-team \
    POST /api/v2/variables '{"key":"ui_bad_team_var","value":"x","team_name":123}' \
    POST "$U/variables" '{"body":{"key":"ui_bad_team_var","value":"x","team_name":123}}'
  step team_a_op "$TEAM_A" rest-var-invalid-mixed \
    POST /api/v2/variables '{"key":" ","value":"x","team_name":123,"zzz":1}' \
    POST /api/v2/variables '{"key":" ","value":"x","team_name":123,"zzz":1}'
  step team_a_op "$TEAM_A" rest-var-invalid-long \
    POST /api/v2/variables '{"key":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","value":"x"}' \
    POST /api/v2/variables '{"key":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx","value":"x"}'
  step team_a_op "$TEAM_A" var-patch-ui-own \
    PATCH "/api/v2/variables/ui_a_var?update_mask=value&update_mask=description" '{"key":"ui_a_var","value":"v2","description":null,"team_name":null}' \
    PATCH "$U/variables?variable_key=ui_a_var" '{"body":{"key":"ui_a_var","value":"v2","description":null,"team_name":null,"update_mask":["value","description"]}}'
  step team_a_op "$TEAM_A" var-patch-ui-value \
    PATCH "/api/v2/variables/ui_a_var?update_mask=value" '{"key":"ui_a_var","value":"v3","team_name":null}' \
    PATCH "$U/variables?variable_key=ui_a_var" '{"body":{"key":"ui_a_var","value":"v3","team_name":null,"update_mask":["value"]}}'
  step team_b_op "$TEAM_B" var-patch-ui-other \
    PATCH "/api/v2/variables/ui_a_var?update_mask=value" '{"key":"ui_a_var","value":"no","team_name":null}' \
    PATCH "$U/variables?variable_key=ui_a_var" '{"body":{"key":"ui_a_var","value":"no","team_name":null,"update_mask":["value"]}}'
  step team_a_op "$TEAM_A" var-patch-ui-missing \
    PATCH /api/v2/variables/missing_var '{"key":"missing_var","value":"x","team_name":null}' \
    PATCH "$U/variables?variable_key=missing_var" '{"body":{"key":"missing_var","value":"x","team_name":null}}'
  step team_a_op "$TEAM_A" var-patch-ui-mismatch \
    PATCH /api/v2/variables/ui_a_var '{"key":"wrong","value":"x","team_name":null}' \
    PATCH "$U/variables?variable_key=ui_a_var" '{"body":{"key":"wrong","value":"x","team_name":null}}'
  step team_a_op "$TEAM_A" var-patch-ui-immutable \
    PATCH "/api/v2/variables/ui_a_var?update_mask=key" '{"key":"ui_a_var","value":"x","team_name":null}' \
    PATCH "$U/variables?variable_key=ui_a_var" '{"body":{"key":"ui_a_var","value":"x","team_name":null,"update_mask":["key"]}}'
  step team_a_op "$TEAM_A" var-delete-ui-own \
    DELETE /api/v2/variables/ui_a_var - \
    DELETE "$U/variables?variable_key=ui_a_var" -
  step team_a_op "$TEAM_A" var-delete-ui-again \
    DELETE /api/v2/variables/ui_a_var - \
    DELETE "$U/variables?variable_key=ui_a_var" -
  step team_b_op "$TEAM_B" var-delete-ui-other \
    DELETE /api/v2/variables/ui_a_json - \
    DELETE "$U/variables?variable_key=ui_a_json" -
  step team_a_op "$TEAM_A" var-delete-ui-json \
    DELETE /api/v2/variables/ui_a_json - \
    DELETE "$U/variables?variable_key=ui_a_json" -
  step op_none "$OP_NONE" var-delete-ui-global \
    DELETE /api/v2/variables/ui_n_var - \
    DELETE "$U/variables?variable_key=ui_n_var" -

  # Admin resources: connections and connection test.
  step team_a_op "$TEAM_A" conn-create-ui-a \
    POST /api/v2/connections '{"connection_id":"ui_a_conn","conn_type":"fs","description":"A","host":null,"login":"u","password":"secret","schema":null,"port":null,"extra":"{\"path\":\"/\"}","team_name":"team_a"}' \
    POST "$U/connections" '{"body":{"connection_id":"ui_a_conn","conn_type":"fs","description":"A","host":null,"login":"u","password":"secret","schema":null,"port":null,"extra":"{\"path\":\"/\"}","team_name":"team_a"}}'
  step op_none "$OP_NONE" conn-create-ui-global \
    POST /api/v2/connections '{"connection_id":"ui_n_conn","conn_type":"http"}' \
    POST "$U/connections" '{"body":{"connection_id":"ui_n_conn","conn_type":"http"}}'
  step team_a_op "$TEAM_A" rest-conn-invalid-mixed \
    POST /api/v2/connections '{"connection_id":"bad id","conn_type":1,"port":"x","extra":"not json","zzz":1}' \
    POST /api/v2/connections '{"connection_id":"bad id","conn_type":1,"port":"x","extra":"not json","zzz":1}'
  step team_a_op "$TEAM_A" conn-create-ui-other \
    POST /api/v2/connections '{"connection_id":"ui_no_conn","conn_type":"http","team_name":"team_b"}' \
    POST "$U/connections" '{"body":{"connection_id":"ui_no_conn","conn_type":"http","team_name":"team_b"}}'
  step team_b_op "$TEAM_B" conn-patch-ui-other \
    PATCH "/api/v2/connections/ui_a_conn?update_mask=host" '{"connection_id":"ui_a_conn","conn_type":"fs","host":"nope"}' \
    PATCH "$U/connections?connection_id=ui_a_conn" '{"body":{"connection":{"connection_id":"ui_a_conn","conn_type":"fs","host":"nope"},"update_mask":["host"]}}'
  step team_a_op "$TEAM_A" conn-patch-ui-own \
    PATCH "/api/v2/connections/ui_a_conn?update_mask=host&update_mask=description" '{"connection_id":"ui_a_conn","conn_type":"fs","description":"A2","host":"new.invalid","login":null,"password":null,"schema":null,"port":null,"extra":null,"team_name":null}' \
    PATCH "$U/connections?connection_id=ui_a_conn" '{"body":{"connection":{"connection_id":"ui_a_conn","conn_type":"fs","description":"A2","host":"new.invalid","login":null,"password":null,"schema":null,"port":null,"extra":null,"team_name":null},"update_mask":["host","description"]}}'
  step team_a_op "$TEAM_A" conn-patch-ui-masked \
    PATCH "/api/v2/connections/ui_a_conn?update_mask=password" '{"connection_id":"ui_a_conn","conn_type":"fs","password":"***"}' \
    PATCH "$U/connections?connection_id=ui_a_conn" '{"body":{"connection":{"connection_id":"ui_a_conn","conn_type":"fs","password":"***"},"update_mask":["password"]}}'
  step team_a_op "$TEAM_A" conn-test-ui-stored \
    POST /api/v2/connections/test '{"connection_id":"ui_a_conn"}' \
    POST "$U/connections/test" '{"body":{"connection_id":"ui_a_conn"}}'
  step team_b_op "$TEAM_B" conn-test-ui-other \
    POST /api/v2/connections/test '{"connection_id":"ui_a_conn"}' \
    POST "$U/connections/test" '{"body":{"connection_id":"ui_a_conn"}}'
  step team_a_op "$TEAM_A" conn-patch-ui-clear-team \
    PATCH "/api/v2/connections/ui_a_conn?update_mask=team_name" '{"connection_id":"ui_a_conn","conn_type":"fs","team_name":null}' \
    PATCH "$U/connections?connection_id=ui_a_conn" '{"body":{"connection":{"connection_id":"ui_a_conn","conn_type":"fs","team_name":null},"update_mask":["team_name"]}}'
  step team_b_op "$TEAM_B" conn-delete-ui-other \
    DELETE /api/v2/connections/ui_a_conn - \
    DELETE "$U/connections?connection_id=ui_a_conn" -
  step team_a_op "$TEAM_A" conn-delete-ui-own \
    DELETE /api/v2/connections/ui_a_conn - \
    DELETE "$U/connections?connection_id=ui_a_conn" -
  step team_a_op "$TEAM_A" conn-delete-ui-again \
    DELETE /api/v2/connections/ui_a_conn - \
    DELETE "$U/connections?connection_id=ui_a_conn" -
  step op_none "$OP_NONE" conn-delete-ui-global \
    DELETE /api/v2/connections/ui_n_conn - \
    DELETE "$U/connections?connection_id=ui_n_conn" -

  # Assets: state store, events and materialize.
  step team_a_op "$TEAM_A" asset-store-ui-put \
    PUT /api/v2/assets/920001/state-store/ui_k '{"value":{"x":1}}' \
    PUT "$U/assets/state-store?asset_id=920001&key=ui_k" '{"body":{"value":{"x":1}}}'
  step team_a_op "$TEAM_A" asset-store-ui-put-slash \
    PUT /api/v2/assets/920001/state-store/a/b '{"value":"two"}' \
    PUT "$U/assets/state-store?asset_id=920001&key=a%2Fb" '{"body":{"value":"two"}}'
  step viewer_a "$VIEWER_A" asset-store-ui-viewer \
    PUT /api/v2/assets/920001/state-store/ui_no '{"value":1}' \
    PUT "$U/assets/state-store?asset_id=920001&key=ui_no" '{"body":{"value":1}}'
  step team_a_op "$TEAM_A" asset-store-ui-delete-key \
    DELETE /api/v2/assets/920001/state-store/ui_k - \
    DELETE "$U/assets/state-store?asset_id=920001&key=ui_k" -
  step team_a_op "$TEAM_A" asset-store-ui-delete-slash \
    DELETE /api/v2/assets/920001/state-store/a/b - \
    DELETE "$U/assets/state-store?asset_id=920001&key=a%2Fb" -
  step team_a_op "$TEAM_A" asset-store-ui-clear \
    DELETE /api/v2/assets/920001/state-store - \
    DELETE "$U/assets/state-store?asset_id=920001" -
  step team_a_op "$TEAM_A" asset-events-ui \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"ui":1}}' \
    POST "$U/assets/events" '{"body":{"asset_id":920005,"extra":{"ui":1}}}'
  step team_b_op "$TEAM_B" asset-materialize-ui-denied \
    POST /api/v2/assets/920001/materialize '{}' \
    POST "$U/assets/materialize?asset_id=920001" '{}'
  step team_a_op "$TEAM_A" asset-materialize-ui \
    POST /api/v2/assets/920001/materialize '{}' \
    POST "$U/assets/materialize?asset_id=920001" '{}'
  step team_a_op "$TEAM_A" asset-materialize-ui-missing \
    POST /api/v2/assets/999999/materialize '{}' \
    POST "$U/assets/materialize?asset_id=999999" '{}'

  # Backfills: dry run, create and lifecycle.
  step team_a_op "$TEAM_A" backfill-dry-ui \
    POST /api/v2/backfills/dry_run '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}' \
    POST "$U/backfills/dry_run" '{"body":{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}}'
  step team_a_op "$TEAM_A" backfill-create-ui \
    POST /api/v2/backfills '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}' \
    POST "$U/backfills" '{"body":{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}}'
  step team_b_op "$TEAM_B" backfill-create-ui-other \
    POST /api/v2/backfills '{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}' \
    POST "$U/backfills" '{"body":{"dag_id":"ui_parity_healthy","from_date":"2026-01-10T00:00:00Z","to_date":"2026-01-12T12:00:00Z"}}'
  step team_b_op "$TEAM_B" backfill-pause-ui-other \
    PUT /api/v2/backfills/980003/pause - \
    PUT "$U/backfills/980003/pause" -
  step team_a_op "$TEAM_A" backfill-pause-ui \
    PUT /api/v2/backfills/980003/pause - \
    PUT "$U/backfills/980003/pause" -
  step team_a_op "$TEAM_A" backfill-unpause-ui \
    PUT /api/v2/backfills/980003/unpause - \
    PUT "$U/backfills/980003/unpause" -
  step team_a_op "$TEAM_A" backfill-cancel-ui \
    PUT /api/v2/backfills/980003/cancel - \
    PUT "$U/backfills/980003/cancel" -
  step team_a_op "$TEAM_A" backfill-pause-ui-missing \
    PUT /api/v2/backfills/999999/pause - \
    PUT "$U/backfills/999999/pause" -

  # New REST prerequisite: POST /api/v2/assets/events with multi-team consumer filtering.
  step viewer_a "$VIEWER_A" rest-event-viewer \
    POST /api/v2/assets/events '{"asset_id":920005}' \
    POST /api/v2/assets/events '{"asset_id":920005}'
  step team_a_op "$TEAM_A" rest-event-a-default \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a"}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a"}}'
  step team_a_op "$TEAM_A" rest-event-a-filter \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a2"},"access_control":{"consumer_teams":["team_c"],"allow_global":false}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a2"},"access_control":{"consumer_teams":["team_c"],"allow_global":false}}'
  step team_a_op "$TEAM_A" rest-event-a-filter-b \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a3"},"access_control":{"consumer_teams":["team_b"],"allow_global":false}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"a3"},"access_control":{"consumer_teams":["team_b"],"allow_global":false}}'
  step team_b_op "$TEAM_B" rest-event-b-default \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"b"}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"b"}}'
  step op_none "$OP_NONE" rest-event-op-default \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"n"}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"n"}}'
  step op_none "$OP_NONE" rest-event-op-noglobal \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"n2"},"access_control":{"allow_global":false}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"extra":{"from":"n2"},"access_control":{"allow_global":false}}'
  step team_a_op "$TEAM_A" rest-event-partition \
    POST /api/v2/assets/events '{"asset_id":920005,"partition_key":"2026-01-01","extra":{"from":"p"}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"partition_key":"2026-01-01","extra":{"from":"p"}}'
  step team_a_op "$TEAM_A" rest-event-missing \
    POST /api/v2/assets/events '{"asset_id":999999,"extra":{}}' \
    POST /api/v2/assets/events '{"asset_id":999999,"extra":{}}'
  step team_a_op "$TEAM_A" rest-event-invalid-field \
    POST /api/v2/assets/events '{"asset_id":920005,"unknown":1}' \
    POST /api/v2/assets/events '{"asset_id":920005,"unknown":1}'
  step team_a_op "$TEAM_A" rest-event-invalid-ac \
    POST /api/v2/assets/events '{"asset_id":920005,"access_control":{"allow_global":"maybe"}}' \
    POST /api/v2/assets/events '{"asset_id":920005,"access_control":{"allow_global":"maybe"}}'
  step team_a_op "$TEAM_A" rest-event-invalid-mixed \
    POST /api/v2/assets/events '{"unknown":1,"access_control":{"allow_global":"maybe","x":1}}' \
    POST /api/v2/assets/events '{"unknown":1,"access_control":{"allow_global":"maybe","x":1}}'
  step team_a_op "$TEAM_A" rest-event-invalid-asset-underscore \
    POST /api/v2/assets/events '{"asset_id":"_920005"}' \
    POST /api/v2/assets/events '{"asset_id":"_920005"}'
  step viewer_a "$VIEWER_A" rest-event-invalid-viewer \
    POST /api/v2/assets/events '{"asset_id":920005,"unknown":1}' \
    POST /api/v2/assets/events '{"asset_id":920005,"unknown":1}'
  step team_a_op "$TEAM_A" rest-event-invalid-json \
    POST /api/v2/assets/events '{"asset_id":920005' \
    POST /api/v2/assets/events '{"asset_id":920005'

  # Dags UI DELETE and new REST DELETE prerequisites (last: removes seeded rows).
  step team_a_op "$TEAM_A" delete-dag-ui-other \
    DELETE "$F" - \
    DELETE "$U/dags?dag_id=ui_parity_failed" -
  step team_b_op "$TEAM_B" delete-dag-ui-own \
    DELETE "$F" - \
    DELETE "$U/dags?dag_id=ui_parity_failed" -
  step team_b_op "$TEAM_B" delete-dag-ui-again \
    DELETE "$F" - \
    DELETE "$U/dags?dag_id=ui_parity_failed" -
  step team_a_op "$TEAM_A" rest-delete-dag-other \
    DELETE "$M" - \
    DELETE "$M" -
  step admin "$ADMIN" rest-delete-dag-running \
    DELETE "$S" - \
    DELETE "$S" -
  step team_b_op "$TEAM_B" rest-delete-dag-own \
    DELETE "$M" - \
    DELETE "$M" -
  step team_b_op "$TEAM_B" rest-delete-dag-again \
    DELETE "$M" - \
    DELETE "$M" -
  step admin "$ADMIN" rest-delete-dag-missing \
    DELETE /api/v2/dags/missing - \
    DELETE /api/v2/dags/missing -

  # New REST prerequisite: DELETE a Task Instance (all attempts).
  step team_b_op "$TEAM_B" rest-delete-ti-other \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" - \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" -
  step viewer_a "$VIEWER_A" rest-delete-ti-viewer \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" - \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" -
  step team_a_op "$TEAM_A" rest-delete-ti-own \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" - \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" -
  step team_a_op "$TEAM_A" rest-delete-ti-again \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" - \
    DELETE "$H/dagRuns/$RUN_H/taskInstances/transform_b" -
  step op_none "$OP_NONE" rest-delete-ti-teamless \
    DELETE "$S/dagRuns/$RUN_S/taskInstances/state_queued" - \
    DELETE "$S/dagRuns/$RUN_S/taskInstances/state_queued" -
  step team_a_op "$TEAM_A" rest-delete-ti-missing-dag \
    DELETE /api/v2/dags/missing/dagRuns/r/taskInstances/t - \
    DELETE /api/v2/dags/missing/dagRuns/r/taskInstances/t -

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
[ -s "$TMP/fallback-nm" ] || { echo "expected the non-multi-team new REST route to proxy" >&2; exit 1; }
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

echo "teams-writes-ui: $(grep -c '^###' "$TMP/ref.out") calls match 3.4.1, 0 fallbacks; non-multi-team and FAB+multi_team checks passed"
