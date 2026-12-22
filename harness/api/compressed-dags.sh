#!/usr/bin/env bash
# Row CZ: a database seeded by Airflow 3.4.1 with `[core] compress_serialized_dags = True`
# (several Dags, two versions of a mapped Dag, a scheduled Dag) must look the same through the
# reference API/scheduler and the Rust stack: the Rust startup rewrites compressed rows to `data`
# without changing ids/hashes/timestamps/versions, then schedules, triggers, clears on both
# versions, and answers Dag details and the grid identically.
#
#   harness/api/compressed-dags.sh original   # reference api-server + scheduler
#   harness/api/compressed-dags.sh --rust     # Rust front door + native scheduler
#   harness/api/compressed-dags.sh --scale    # 1000 compressed rows: sweep time and peak RSS
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
IMAGE="${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}"
NETWORK="${CZ_NETWORK:-airflow-original_default}"
DB="${CZ_DB:-cz_compressed_check}"
SEED_DB="${DB}_seed"
REF_PORT="${CZ_REF_PORT:-18480}"
RUST_PORT="${CZ_RUST_PORT:-18481}"
DB_PORT="${AIRFLOW_DB_PORT:-15432}"
JWT_SECRET="compressed-dags-harness-secret-compressed-dags-harness-secret"
FERNET_KEY="MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
API_NAME="cz-compressed-api"
SCHED_NAME="cz-compressed-scheduler"
TMP="$(mktemp -d)"
FRONT=""
SCHED_PID=""

psql_admin() {
  $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
    -c "$1" >/dev/null
}
psql_db() {
  $COMPOSE exec -T postgres psql -U airflow -d "$1" -X -q -A -t -v ON_ERROR_STOP=1 \
    -c "$2" < /dev/null
}
psql_seed() { psql_db "$SEED_DB" "$1"; }
psql_q() { psql_db "$DB" "$1"; }

cleanup() {
  [ -n "$FRONT" ] && { kill "$FRONT" 2>/dev/null || true; wait "$FRONT" 2>/dev/null || true; }
  [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null || true
  kill_own "target/debug/run-original-stack"
  kill_own "scripts/port-forward.py"
  docker rm -f "$API_NAME" "$SCHED_NAME" >/dev/null 2>&1 || true
  psql_admin "drop database if exists $DB with (force)" >/dev/null 2>&1 || true
  psql_admin "drop database if exists $SEED_DB with (force)" >/dev/null 2>&1 || true
  rm -f dags/compressed_probe.py dags/compressed_schedule_probe.py dags/compressed_plain_probe.py
  rm -rf "$TMP"
}
trap cleanup EXIT

wait_for_url() {
  local url="$1" name="$2"
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$url/api/v2/version" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "$name did not become healthy" >&2
  docker logs --tail 30 "$API_NAME" >&2 || true
  [ -f "$TMP/front.log" ] && cat "$TMP/front.log" >&2 || true
  exit 1
}

reference_cmd() {
  $COMPOSE exec -T \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@postgres/$1" \
    -e AIRFLOW__CORE__COMPRESS_SERIALIZED_DAGS=True \
    -e AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True \
    airflow-apiserver bash -c "$2" < /dev/null
}

seed_compressed_db() {
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname in ('$SEED_DB', '$DB') and pid <> pg_backend_pid()" || true
  psql_admin "drop database if exists $SEED_DB with (force)"
  psql_admin "drop database if exists $DB with (force)"
  psql_admin "create database $SEED_DB owner airflow"
  cp harness/api/fixtures/compressed_probe_v1.py dags/compressed_probe.py
  cp harness/api/fixtures/compressed_schedule_probe.py dags/compressed_schedule_probe.py
  cp harness/api/fixtures/compressed_plain_probe.py dags/compressed_plain_probe.py
  reference_cmd "$SEED_DB" \
    'airflow db migrate >/dev/null 2>&1 &&
     airflow users create --username root --password rootpw --firstname Root --lastname Admin --email root@example.com --role Admin >/dev/null 2>&1 &&
     airflow dags reserialize >/dev/null 2>&1'
  local compressed_rows
  compressed_rows=$(psql_seed "select count(*) from serialized_dag s join dag_version v on v.id = s.dag_version_id
                               where s.dag_id in ('compressed_probe', 'compressed_schedule_probe', 'compressed_plain_probe')
                                 and s.data_compressed is not null and s.data->'dag' is null")
  if [ "$compressed_rows" != "3" ]; then
    echo "seed: expected 3 compressed Dag versions, got $compressed_rows" >&2
    exit 1
  fi
  # Pin version 1 with a run, then change the file so a second compressed version is written.
  local v1
  v1=$(psql_seed "select id from dag_version where dag_id = 'compressed_probe' and version_number = 1")
  psql_seed "insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, created_dag_version_id)
             values (nextval('dag_run_id_seq'), 'compressed_probe', 'seed_pin', 'manual', now(), 'success', now(), '$v1'::uuid)" >/dev/null
  psql_seed "insert into task_instance (id, task_id, dag_id, run_id, try_number, pool, pool_slots, state, working_set, dag_version_id)
             values ('00000000-0000-4000-8000-0000000000f1'::uuid, 'work', 'compressed_probe', 'seed_pin', 1,
                     'default_pool', 1, 'success', true, '$v1'::uuid)" >/dev/null
  cp harness/api/fixtures/compressed_probe_v2.py dags/compressed_probe.py
  reference_cmd "$SEED_DB" 'airflow dags reserialize >/dev/null 2>&1'
  local versions
  versions=$(psql_seed "select count(*) from serialized_dag s join dag_version v on v.id = s.dag_version_id
                        where s.dag_id = 'compressed_probe' and s.data_compressed is not null and s.data->'dag' is null")
  if [ "$versions" != "2" ]; then
    echo "seed: expected 2 compressed versions of compressed_probe, got $versions" >&2
    exit 1
  fi
  psql_seed "delete from task_instance where dag_id = 'compressed_probe' and run_id = 'seed_pin';
             delete from dag_run where dag_id = 'compressed_probe' and run_id = 'seed_pin';
             update dag_version set bundle_version = case version_number when 1 then 'v1' when 2 then 'v2' end
              where dag_id = 'compressed_probe';
             update dag set is_paused = false,
                            next_dagrun = '2026-12-19T00:00:00Z',
                            next_dagrun_data_interval_start = '2026-12-19T00:00:00Z',
                            next_dagrun_data_interval_end = '2026-12-20T00:00:00Z',
                            next_dagrun_create_after = '2026-12-20T00:00:00Z'
              where dag_id = 'compressed_schedule_probe'" >/dev/null
  psql_admin "create database $DB owner airflow template $SEED_DB"
}

start_ref_api() {
  docker rm -f "$API_NAME" >/dev/null 2>&1 || true
  docker run -d --name "$API_NAME" --network "$NETWORK" -p "127.0.0.1:$REF_PORT:8080" \
    -v "$PWD/config:/opt/airflow/config:ro" \
    -v "$PWD/dags:/opt/airflow/dags:ro" \
    -v "$PWD/scripts:/opt/airflow/scripts:ro" \
    -e AIRFLOW_CONFIG=/opt/airflow/config/airflow.cfg \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@postgres/$DB" \
    -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
    -e AIRFLOW__API__SECRET_KEY=compressed-dags-harness \
    -e AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY" \
    -e AIRFLOW__API_AUTH__JWT_SECRET="$JWT_SECRET" \
    -e AIRFLOW__API_AUTH__JWT_ISSUER=airflow \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    --entrypoint bash "$IMAGE" -c 'exec airflow api-server --port 8080 --workers 1' >/dev/null
  wait_for_url "http://localhost:$REF_PORT" "reference api-server"
}

start_rust_front() {
  (
    export AIRFLOW_HOME="$PWD"
    export AIRFLOW_CONFIG="$PWD/config/airflow.cfg"
    export AIRFLOW__RUST_UI__MODE=rust
    export PORT="$RUST_PORT"
    export RUST_FALLBACK_LOG="$TMP/fallback.log"
    export RUST_ORIGINAL_COMMAND=".venv/bin/python scripts/port-forward.py {port} 127.0.0.1 $REF_PORT"
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:$DB_PORT/$DB"
    export AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager
    export AIRFLOW__API__SECRET_KEY=compressed-dags-harness
    export AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY"
    export AIRFLOW__API_AUTH__JWT_SECRET="$JWT_SECRET"
    export AIRFLOW__API_AUTH__JWT_ISSUER=airflow
    export RUST_API_METADATA_CHILD="docker exec -i $API_NAME python3.13 /opt/airflow/scripts/metadata_child.py"
    exec target/debug/run-original-stack
  ) > "$TMP/front.log" 2>&1 &
  FRONT=$!
  wait_for_url "http://localhost:$RUST_PORT" "rust front door"
}

start_reference_scheduler() {
  docker rm -f "$SCHED_NAME" >/dev/null 2>&1 || true
  docker run -d --name "$SCHED_NAME" --network "$NETWORK" \
    -v "$PWD/config:/opt/airflow/config:ro" \
    -v "$PWD/dags:/opt/airflow/dags:ro" \
    -e AIRFLOW_CONFIG=/opt/airflow/config/airflow.cfg \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@postgres/$DB" \
    -e AIRFLOW__CELERY__BROKER_URL="redis://:@redis:6379/1" \
    -e AIRFLOW__CELERY__RESULT_BACKEND="db+postgresql+psycopg://airflow:airflow@postgres/$DB" \
    -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
    -e AIRFLOW__API_AUTH__JWT_SECRET="$JWT_SECRET" \
    -e AIRFLOW__API_AUTH__JWT_ISSUER=airflow \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=false \
    --entrypoint bash "$IMAGE" -c 'exec airflow scheduler' >/dev/null
}

start_rust_scheduler() {
  (
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:$DB_PORT/$DB"
    export RUST_SCHEDULER_REDIS_URL="redis://localhost:${AIRFLOW_REDIS_PORT:-16379}/1"
    export AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager
    export AIRFLOW__API_AUTH__JWT_SECRET="$JWT_SECRET"
    export AIRFLOW__API_AUTH__JWT_ISSUER=airflow
    sh scripts/run-rust-scheduler.sh
  ) > "$TMP/scheduler.log" 2>&1 &
  SCHED_PID=$!
}

run_mode() {
  seed_compressed_db
  local reference_base="http://localhost:$REF_PORT"
  local base="$reference_base"
  start_ref_api
  local token
  token=$(curl -sS -H 'Content-Type: application/json' -d '{"username":"root","password":"rootpw"}' \
    "$reference_base/auth/token" |
    .venv/bin/python -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')

  # Create the mapped clear fixtures through the reference API so both sides start from identical
  # mapped task instances (run creation's literal expansion is another row's scope).
  for spec in \
    'run_v1|{"dag_run_id":"run_v1","logical_date":"2026-11-19T00:00:00Z","bundle_version":"v1"}' \
    'run_v2|{"dag_run_id":"run_v2","logical_date":"2026-11-20T00:00:00Z","bundle_version":"v2"}'; do
    body="${spec#*|}"
    curl -sS -o /dev/null -f -X POST -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' -d "$body" \
      "$reference_base/api/v2/dags/compressed_probe/dagRuns"
  done
  psql_q "update dag_run set state = 'success', start_date = '2026-11-19T00:00:00Z', end_date = '2026-11-19T00:00:03Z'
           where dag_id = 'compressed_probe' and run_id like 'run_%';
          update task_instance set state = 'success', try_number = 1, start_date = '2026-11-19T00:00:01Z',
                 end_date = '2026-11-19T00:00:02Z', duration = 1.0, hostname = 'worker-host', unixname = 'default'
           where dag_id = 'compressed_probe' and run_id like 'run_%' and working_set" >/dev/null

  if [ "$MODE" = "--rust" ]; then
    local before="$TMP/before.txt" after="$TMP/after.txt"
    psql_q "select id::text || '|' || dag_id || '|' || dag_hash || '|' || created_at || '|' || last_updated || '|' || dag_version_id::text
              from serialized_dag order by id" > "$before"
    local versions_before
    versions_before=$(psql_q "select count(*) from dag_version")
    start_rust_front
    base="http://localhost:$RUST_PORT"
    psql_q "select id::text || '|' || dag_id || '|' || dag_hash || '|' || created_at || '|' || last_updated || '|' || dag_version_id::text
              from serialized_dag order by id" > "$after"
    diff -u "$before" "$after" >&2
    [ "$(psql_q "select count(*) from serialized_dag where data_compressed is not null")" = "0" ] || {
      echo "rust startup left compressed rows" >&2; exit 1; }
    [ "$(psql_q "select count(*) from dag_version")" = "$versions_before" ] || {
      echo "rust startup created a Dag version" >&2; exit 1; }
  fi

  # Scheduler: one deterministic due slot becomes one scheduled run on both sides.
  if [ "$MODE" = "--rust" ]; then
    start_rust_scheduler
  else
    start_reference_scheduler
  fi
  for _ in $(seq 1 90); do
    [ "$(psql_q "select count(*) from dag_run where dag_id = 'compressed_schedule_probe'")" -ge 1 ] && break
    sleep 1
  done
  [ "$(psql_q "select count(*) from dag_run where dag_id = 'compressed_schedule_probe'")" -ge 1 ] || {
    echo "scheduler did not create the scheduled run" >&2
    docker logs --tail 30 "$SCHED_NAME" >&2 || true
    cat "$TMP/scheduler.log" >&2 || true
    exit 1
  }
  if [ "$MODE" = "--rust" ]; then
    kill "$SCHED_PID" 2>/dev/null || true
    wait "$SCHED_PID" 2>/dev/null || true
    SCHED_PID=""
  else
    docker rm -f "$SCHED_NAME" >/dev/null 2>&1 || true
  fi

  create_run() {
    curl -sS -o "$TMP/create.json" -w '%{http_code}' -X POST \
      -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$2" "$base/api/v2/dags/$1/dagRuns"
  }

  clear_call() {
    local run="$1" body="$2"
    printf '### clear %s\n' "$run"
    curl -sS -o "$TMP/clear.json" -w 'status=%{http_code}\n' -X POST \
      -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$body" \
      "$base/api/v2/dags/compressed_probe/dagRuns/$run/clear"
    .venv/bin/python - "$TMP/clear.json" <<'PY'
import json, re, sys
data = json.load(open(sys.argv[1]))
items = data.get("task_instances") if isinstance(data, dict) else None
if isinstance(items, list):
    items.sort(key=lambda ti: (ti["task_id"], ti.get("map_index", -1)))
text = json.dumps(data, sort_keys=True, separators=(",", ":"))
text = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", text)
text = re.sub(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z", "<t>", text)
print(text)
PY
  }

  # Dag details and grid actually read `serialized_dag.data->'dag'`.
  details_projection() {
    curl -sS -f -H "Authorization: Bearer $token" "$base/api/v2/dags/compressed_probe/details" |
      .venv/bin/python -c '
import json, re, sys
d = json.load(sys.stdin)
d.pop("last_parsed", None)
d.pop("last_parsed_time", None)
if "file_token" in d:
    d["file_token"] = "<token>"
text = json.dumps(d, sort_keys=True, separators=(",", ":"))
text = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", text)
text = re.sub(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z", "<t>", text)
print(text)
'
  }
  grid_structure_projection() {
    local path
    if [ "$MODE" = "--rust" ]; then
      path="/ui/api/grid/structure/compressed_probe?query=limit%3D100"
    else
      path="/ui/grid/structure/compressed_probe?limit=100"
    fi
    curl -sS -f -H "Authorization: Bearer $token" "$base$path" |
      .venv/bin/python -c '
import json, sys
def clean(node):
    out = {k: node.get(k) for k in ("id", "label", "is_mapped", "setup_teardown_type", "doc_md")
           if node.get(k) not in (None, False)}
    if node.get("children") is not None:
        out["children"] = [clean(child) for child in node["children"]]
    return out
print(json.dumps([clean(n) for n in json.load(sys.stdin)], sort_keys=True, separators=(",", ":")))
'
  }
  grid_runs_projection() {
    local path
    if [ "$MODE" = "--rust" ]; then
      path="/ui/api/grid/runs/compressed_probe?query=order_by%3D-run_after"
    else
      path="/ui/grid/runs/compressed_probe?order_by=-run_after"
    fi
    curl -sS -f -H "Authorization: Bearer $token" "$base$path" |
      .venv/bin/python -c '
import json, sys
out = []
for run in json.load(sys.stdin):
    out.append({
        "run_id": run.get("run_id"),
        "state": run.get("state"),
        "run_type": run.get("run_type"),
        "has_note": run.get("has_note"),
        "dag_versions": sorted(
            ({k: v.get(k) for k in ("version_number", "bundle_version")}
             for v in run.get("dag_versions") or []),
            key=lambda v: v["version_number"],
        ),
    })
out.sort(key=lambda run: run["run_id"])
print(json.dumps(out, sort_keys=True, separators=(",", ":")))
'
  }

  {
    printf '### scheduler\n'
    psql_q "select run_id || '|' || logical_date || '|' || data_interval_start || '|' || data_interval_end || '|' ||
                   run_after || '|' || run_type || '|' ||
                   coalesce((select version_number::text from dag_version where id = created_dag_version_id), '-')
              from dag_run where dag_id = 'compressed_schedule_probe' and logical_date = '2026-12-19T00:00:00Z'"
    printf '### scheduler-tasks\n'
    psql_q "select string_agg(distinct task_id, ',' order by task_id)
              from task_instance where dag_id = 'compressed_schedule_probe'
                and run_id = 'scheduled__2026-12-20T00:00:00+00:00'"
    printf '### mapped-runs\n'
    psql_q "select dr.run_id || '|' || coalesce(v.version_number::text, '-') || '|' ||
                   coalesce(dr.bundle_version, '-') || '|' ||
                   (select count(*) from task_instance ti where ti.dag_id = dr.dag_id and ti.run_id = dr.run_id)
              from dag_run dr left join dag_version v on v.id = dr.created_dag_version_id
             where dr.dag_id = 'compressed_probe' order by dr.run_id"
    local plain_status
    plain_status=$(create_run compressed_plain_probe '{"dag_run_id":"plain_run","logical_date":"2026-11-19T00:00:00Z"}')
    printf '### trigger-plain %s\n' "$plain_status"
    psql_q "select dr.run_id || '|' || dr.run_type || '|' || coalesce(dr.state, '-') || '|' ||
                   coalesce(v.version_number::text, '-')
              from dag_run dr left join dag_version v on v.id = dr.created_dag_version_id
             where dr.dag_id = 'compressed_plain_probe' order by dr.run_id"
    psql_q "select task_id || '|' || region_index || '|' || try_number || '|' ||
                   coalesce(state, '-') || '|' || coalesce(operator, '-') || '|' ||
                   coalesce((select version_number::text from dag_version where id = dag_version_id), '-')
              from task_instance where dag_id = 'compressed_plain_probe'
             order by task_id, region_index, try_number"
    printf '### details\n'
    details_projection
    printf '\n### grid-structure\n'
    grid_structure_projection
    printf '\n### grid-runs\n'
    grid_runs_projection
    printf '\n'
    clear_call run_v1 '{"dry_run":false,"note":"v1"}'
    clear_call run_v2 '{"dry_run":false,"note":"v2"}'
    printf '### runs-after\n'
    psql_q "select dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                   coalesce((select version_number::text from dag_version where id = dr.created_dag_version_id), '-') || '|' ||
                   coalesce(n.content, '-')
              from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
             where dr.dag_id = 'compressed_probe' order by dr.run_id"
    printf '### tis-after\n'
    psql_q "select run_id || '|' || task_id || '|' || region_index || '|' || try_number || '|' ||
                   coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                   coalesce(archived_reason, '-') || '|' ||
                   coalesce((select version_number::text from dag_version where id = dag_version_id), '-')
              from task_instance where dag_id = 'compressed_probe'
             order by run_id, task_id, region_index, try_number"
    if [ "$MODE" = "--rust" ] && [ -s "$TMP/fallback.log" ]; then
      echo "compressed Dag probes fell back to the original:" >&2
      cat "$TMP/fallback.log" >&2
      exit 1
    fi
  } > "$TMP/output.txt"
  cat "$TMP/output.txt"
}

scale_mode() {
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = '$DB' and pid <> pg_backend_pid()" || true
  psql_admin "drop database if exists $DB"
  psql_admin "create database $DB owner airflow"
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql://airflow:airflow@localhost:$DB_PORT/$DB" \
    target/debug/airflow db migrate >/dev/null
  # Baseline: same binary/DB with no compressed rows.
  baseline=$(.venv/bin/python - "$DB_PORT" "$DB" <<'PY'
import os, resource, subprocess, sys, time
port, db = sys.argv[1], sys.argv[2]
env = os.environ.copy()
env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"postgresql://airflow:airflow@localhost:{port}/{db}"
start = time.perf_counter()
proc = subprocess.run(["target/debug/airflow", "db", "migrate"], env=env,
                      stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
elapsed = (time.perf_counter() - start) * 1000
if proc.returncode != 0:
    print(proc.stderr, file=sys.stderr); sys.exit(1)
maxrss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
mib = maxrss / 1048576 if sys.platform == "darwin" else maxrss / 1024
print(f"{elapsed:.1f} {mib:.1f}")
PY
)
  # Seed 1000 compressed rows of ~64 KiB JSON each.
  .venv/bin/python - "$TMP/scale.sql" <<'PY'
import json, pathlib, sys, uuid, zlib
fixture = json.load(open("crates/airflow-dagrow/tests/fixtures/serialized.json"))[0]["data"]
out = pathlib.Path(sys.argv[1])
bundle_id = uuid.uuid4()
with out.open("w") as f:
    f.write("insert into dag_bundle (name, active, template_params) values ('dags-folder', true, '{}') on conflict do nothing;\n")
    f.write("insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits) values ('scale_probe', true, false, 'dags-folder', '/opt/airflow/dags/scale.py', 'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);\n")
    f.write("insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, version_data, created_at, last_updated) values ")
    versions = [str(uuid.uuid4()) for _ in range(1000)]
    for number, vid in enumerate(versions, 1):
        sep = "," if number < 1000 else ";\n"
        f.write(f"('{vid}'::uuid, {number}, 'scale_probe', 'dags-folder', null, null, now(), now()){sep}")
    f.write("copy serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated, dag_hash, dag_version_id) from stdin with (format csv);\n")
    for number, vid in enumerate(versions, 1):
        doc = dict(fixture)
        doc["bench_pad"] = ("%04d" % number) * 16384
        blob = zlib.compress(json.dumps(doc, sort_keys=True).encode(), 6)
        sid = uuid.uuid4()
        hexblob = "\\x" + blob.hex()
        f.write(f"{sid},scale_probe,,{hexblob},2026-01-01 00:00:00+00,2026-01-01 00:00:00+00,{number:032x},{vid}\n")
    f.write("\\.\n")
PY
  $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -v ON_ERROR_STOP=1 < "$TMP/scale.sql" >/dev/null
  # Measure the sweep through the real `db migrate` path.
  after=$(.venv/bin/python - "$DB_PORT" "$DB" <<'PY'
import os, resource, subprocess, sys, time
port, db = sys.argv[1], sys.argv[2]
env = os.environ.copy()
env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = f"postgresql://airflow:airflow@localhost:{port}/{db}"
start = time.perf_counter()
proc = subprocess.run(["target/debug/airflow", "db", "migrate"], env=env,
                      stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
elapsed = (time.perf_counter() - start) * 1000
if proc.returncode != 0:
    print(proc.stderr, file=sys.stderr); sys.exit(1)
maxrss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
mib = maxrss / 1048576 if sys.platform == "darwin" else maxrss / 1024
print(f"{elapsed:.1f} {mib:.1f}")
PY
)
  remaining=$(psql_q "select count(*) from serialized_dag where data_compressed is not null")
  rewritten=$(psql_q "select count(*) from serialized_dag where data is not null and data->'dag'->>'dag_id' = 'aggregate_regional_sales'")
  [ "$remaining" = "0" ] || { echo "scale: $remaining compressed rows were not rewritten" >&2; exit 1; }
  [ "$rewritten" = "1000" ] || { echo "scale: only $rewritten rows have data" >&2; exit 1; }
  total_mib=$(psql_q "select round(sum(octet_length(data::text)) / 1048576.0, 1) from serialized_dag")
  echo "scale-baseline: elapsed_ms=${baseline% *} peak_rss_mib=${baseline#* }"
  echo "scale-1000: elapsed_ms=${after% *} peak_rss_mib=${after#* } jsonb_mib=$total_mib rows=1000"
  echo "### existence-query-plan (no compressed rows)"
  $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -c \
    "explain (analyze, buffers) select exists(select 1 from serialized_dag where data_compressed is not null)" < /dev/null
}

if [ "$MODE" = "--scale" ]; then
  scale_mode
else
  run_mode
fi
