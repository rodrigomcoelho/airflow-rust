#!/usr/bin/env bash
# Multi-team system reads: jobs, Dag bundles, import errors, dashboard, health, asset events and
# plugins must match Airflow 3.4.1 byte for byte for SimpleAuthManager callers in team A, team B,
# a Viewer and a team-less Op, answered natively by the front door; FAB answers stay unchanged.
#
# Starts its own PostgreSQL and reference api-server with the UI parity fixtures plus the system
# rows, then the Rust front door against the same metadata DB and a port-forward to the reference.
# Needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-teams-system
PG_PORT="${TEAMS_SYSTEM_PG_PORT:-18960}"
REF_PORT="${TEAMS_SYSTEM_REF_PORT:-18958}"
RUST_PORT="${TEAMS_SYSTEM_RUST_PORT:-18959}"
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

mkdir -p "$TMP/plugins"
cat > "$TMP/plugins/plugin_global.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class AaaGlobalPlugin(AirflowPlugin):
    name = "aaa_global_plugin"
PY
cat > "$TMP/plugins/plugin_team_a.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class BbbTeamAPlugin(AirflowPlugin):
    name = "bbb_team_a_plugin"
    team_name = "team_a"
PY
cat > "$TMP/plugins/plugin_team_b.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class CccTeamBPlugin(AirflowPlugin):
    name = "ccc_team_b_plugin"
    team_name = "team_b"
PY
cat > "$TMP/plugins/plugin_ghost.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class DddGhostPlugin(AirflowPlugin):
    name = "ddd_ghost_plugin"
    team_name = "team_ghost"
PY

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

settings=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
  "AIRFLOW__CORE__MULTI_TEAM=True"
  "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=$USERS"
  "AIRFLOW__API__SECRET_KEY=teams-system-harness"
  "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
  "AIRFLOW__API_AUTH__JWT_SECRET=teams-system-harness-secret-teams-system-harness-secret-sys"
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
  -v "$TMP/plugins:/opt/airflow/plugins:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate && airflow teams create team_a && airflow teams create team_b && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"

docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/seed.sql
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null \
  < harness/ui-parity/fixtures/teams.sql
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
insert into dag_bundle (name, active, version, last_refreshed, signed_url_template, template_params) values
  ('ui_parity_teamless', true, 'fixture-1', '2026-01-15 11:59:00+00', null, null),
  ('ui_parity_empty', true, 'fixture-1', '2026-01-15 11:59:00+00', null, null);
insert into dag_bundle_team (dag_bundle_name, team_name) values
  ('ui_parity_empty', 'team_b');
update dag set bundle_name = 'ui_parity_teamless' where dag_id = 'ui_parity_states';
update dag_version set bundle_name = 'ui_parity_teamless' where dag_id = 'ui_parity_states';

insert into import_error (id, "timestamp", filename, source_reference, bundle_name, stacktrace) values
  (990001, '2026-01-15 11:00:00+00', 'ui_parity_healthy.py', null, 'ui_parity', 'healthy boom'),
  (990002, '2026-01-15 11:01:00+00', 'ui_parity_failed.py', null, 'ui_parity_team_b', 'failed boom'),
  (990003, '2026-01-15 11:02:00+00', 'team_a/broken.py', null, 'ui_parity', 'unregistered boom'),
  (990004, '2026-01-15 11:03:00+00', 'ui_parity_states.py', null, 'ui_parity_teamless', 'states boom'),
  (990005, '2026-01-15 11:04:00+00', 'empty_broken.py', null, 'ui_parity_empty', 'empty boom');

insert into job (id, dag_id, state, job_type, start_date, end_date, latest_heartbeat,
                 executor_class, hostname, unixname, bundle_names) values
  (971001, 'ui_parity_healthy', 'success', 'SchedulerJob', '2026-01-15 06:00:00+00',
   '2026-01-15 06:10:00+00', '2026-01-15 06:10:00+00', 'LocalExecutor', 'scheduler-a', 'airflow', null),
  (971002, 'ui_parity_failed', 'success', 'SchedulerJob', '2026-01-15 05:00:00+00',
   '2026-01-15 05:10:00+00', '2026-01-15 05:10:00+00', 'LocalExecutor', 'scheduler-b', 'airflow', null),
  (971003, 'ui_parity_mapped', 'success', 'SchedulerJob', '2026-01-15 07:00:00+00',
   '2026-01-15 07:10:00+00', '2026-01-15 07:10:00+00', 'LocalExecutor', 'scheduler-c', 'airflow', null),
  (971004, null, 'success', 'SchedulerJob', '2026-01-15 08:00:00+00',
   '2026-01-15 08:10:00+00', '2026-01-15 08:10:00+00', 'LocalExecutor', 'scheduler-d', 'airflow', null),
  (972001, null, 'running', 'TriggererJob', '2026-01-15 06:00:00+00', null,
   '2030-01-01 00:00:00+00', null, 'triggerer-a', 'airflow', null),
  (973001, null, 'running', 'DagProcessorJob', '2026-01-15 06:00:00+00', null,
   '2030-01-01 00:00:00+00', null, 'dagproc-a', 'airflow', '["ui_parity"]'::jsonb);
insert into job_team (job_id, team_name) values
  (971001, 'team_a'), (971002, 'team_b'), (971003, 'team_a'), (971003, 'team_b'),
  (972001, 'team_a');

insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                         source_task_instance_id, source_map_index, "timestamp", partition_key) values
  (970003, 920001, '{}', null, null, null, null, -1, '2026-01-15 07:00:00+00', null),
  (970004, 920002, '{}', 'failing_task', 'ui_parity_failed',
   'scheduled__2026-01-15T05:00:00+00:00', null, -1, '2026-01-15 05:30:00+00', null),
  (970005, 920001, '{}', null, 'ui_parity_states', null, null, -1, '2026-01-15 06:30:00+00', null);
insert into dagrun_asset_event (dag_run_id, event_id) values
  (910001, 970003), (910002, 970003);
SQL

stop_front
env "${settings[@]}" PORT="$RUST_PORT" \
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

probe() {
  local base="$1" who="$2" token="$3"
  for path in \
    /api/v2/jobs \
    '/api/v2/jobs?teams=team_a' \
    '/api/v2/jobs?teams=team_a&teams=team_b' \
    '/api/v2/jobs?teams=team_ghost' \
    '/api/v2/jobs?limit=2&offset=1&order_by=-id' \
    /api/v2/dagBundles \
    '/api/v2/dagBundles?limit=2&offset=1' \
    '/api/v2/dagBundles?order_by=-name' \
    /api/v2/dagBundles/ui_parity \
    /api/v2/dagBundles/ui_parity_team_b \
    /api/v2/dagBundles/ui_parity_teamless \
    /api/v2/dagBundles/ui_parity_empty \
    /api/v2/dagBundles/missing_bundle \
    /api/v2/dagBundles/ui_parity/files \
    /api/v2/dagBundles/ui_parity_team_b/files \
    /api/v2/dagBundles/ui_parity_teamless/files \
    /api/v2/dagBundles/ui_parity_empty/files \
    /ui/dagBundles/count \
    /api/v2/importErrors \
    '/api/v2/importErrors?limit=2&offset=1&order_by=-id' \
    /api/v2/importErrors/990001 \
    /api/v2/importErrors/990002 \
    /api/v2/importErrors/990003 \
    /api/v2/importErrors/990004 \
    /api/v2/importErrors/990005 \
    /api/v2/importErrors/999999 \
    /api/v2/dagStats \
    '/api/v2/dagStats?dag_ids=ui_parity_healthy' \
    '/api/v2/dagStats?dag_ids=ui_parity_healthy&dag_ids=ui_parity_failed' \
    /ui/dashboard/dag_stats \
    '/ui/dashboard/historical_metrics_data?start_date=2026-01-15T00:00:00Z&end_date=2026-01-16T00:00:00Z' \
    '/ui/dashboard/historical_metrics_data?start_date=2026-01-15T05%3A00%3A00Z&end_date=2026-01-15T12%3A00%3A00Z' \
    '/ui/dashboard/historical_metrics_data?end_date=2026-01-16T00:00:00Z' \
    '/ui/dashboard/historical_metrics_data?start_date=bad&end_date=2026-01-16T00:00:00Z' \
    /api/v2/monitor/health \
    '/api/v2/assets?dag_ids=ui_parity_healthy' \
    '/api/v2/assets?dag_ids=ui_parity_healthy&limit=1&offset=1' \
    /api/v2/assets/events \
    '/api/v2/assets/events?source_dag_id=ui_parity_healthy' \
    '/api/v2/assets/events?source_dag_id=ui_parity_failed' \
    '/api/v2/assets/events?asset_id=920001' \
    '/api/v2/assets/events?order_by=-timestamp&limit=2&offset=1' \
    /api/v2/plugins \
    '/api/v2/plugins?limit=1&offset=1'
  do
    call "$base" "$who" "$token" "$path"
  done
}

calls() {
  local base="$1"
  probe "$base" admin "$ADMIN"
  probe "$base" team_a_op "$TEAM_A"
  probe "$base" team_b_op "$TEAM_B"
  probe "$base" viewer_a "$VIEWER"
  probe "$base" op_none "$OP_NONE"
}

# The `/ui/api` plugin server functions must apply the same team filter as the reference plugins
# route: team-scoped plugins are never visible to another team, and pagination is unchanged.
ui_plugins_probe() {
  local who="$1" token="$2" pairs="$3" ui ref want_code got_code
  while IFS='|' read -r ui ref; do
    [ -n "$ui" ] || continue
    want_code="$(curl -sS -o "$TMP/ui-want" -w '%{http_code}' -H "Authorization: Bearer $token" "$REF$ref")"
    got_code="$(curl -sS -o "$TMP/ui-got" -w '%{http_code}' -H "Authorization: Bearer $token" "$RUST$ui")"
    python3 - "$who $ui" "$want_code" "$TMP/ui-want" "$got_code" "$TMP/ui-got" <<'PY'
import json, sys
who, want_code, want_path, got_code, got_path = sys.argv[1:6]
if want_code != got_code:
    print(f"{who}: status want {want_code} got {got_code}", file=sys.stderr)
    sys.exit(1)
if want_code != "200":
    sys.exit(0)
def norm(path):
    data = json.load(open(path))
    return data.get("total_entries"), [(p.get("name"), p.get("team_name")) for p in data.get("plugins", [])]
want, got = norm(want_path), norm(got_path)
if want != got:
    print(f"{who}: plugins want {want} got {got}", file=sys.stderr)
    sys.exit(1)
PY
  done <<< "$pairs"
}

ui_plugins() {
  local who="$1" token="$2"
  ui_plugins_probe "$who" "$token" $'/ui/api/plugins|/api/v2/plugins\n/ui/api/admin/plugins?query=|/api/v2/plugins\n/ui/api/admin/plugins?query=limit%3D2%26offset%3D1|/api/v2/plugins?limit=2&offset=1'
}

ADMIN="$(login root rootpw)"
TEAM_A="$(login team_a_op apw)"
TEAM_B="$(login team_b_op bpw)"
VIEWER="$(login viewer_a vpw)"
OP_NONE="$(login op_none npw)"

: > "$TMP/fallback"
calls "$REF" > "$TMP/ref"
calls "$RUST" > "$TMP/rust"
diff "$TMP/ref" "$TMP/rust"
for spec in "admin:$ADMIN" "team_a_op:$TEAM_A" "team_b_op:$TEAM_B" "viewer_a:$VIEWER" "op_none:$OP_NONE"; do
  ui_plugins "${spec%%:*}" "${spec#*:}"
done
if grep -q '/ui/api' "$TMP/fallback"; then
  echo "the front door proxied ui plugin server functions to the original:" >&2
  grep '/ui/api' "$TMP/fallback" >&2
  exit 1
fi
if [ -s "$TMP/fallback" ]; then
  echo "the front door proxied team-aware reads to the original:" >&2
  head -10 "$TMP/fallback" >&2
  exit 1
fi
echo "teams-system: $(grep -c '^###' "$TMP/ref") answers identical + 15 plugin server function answers, 0 from the original"

# FAB has no teams: its answers must stay unchanged for the same reads.
stop_front
docker rm -f "$NET-api" >/dev/null 2>&1 || true
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
  -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  -e AIRFLOW__API__SECRET_KEY=teams-system-harness \
  -e AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  -e AIRFLOW__API_AUTH__JWT_SECRET=teams-system-harness-secret-teams-system-harness-secret-sys \
  -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e PYTHONDONTWRITEBYTECODE=1 \
  -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  -v "$PWD/scripts:/opt/airflow/scripts:ro" \
  -v "$TMP/plugins:/opt/airflow/plugins:ro" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'airflow db migrate && airflow users create --username fab_admin --role Admin --firstname Fab --lastname Admin --email fab@example.com --password fabpw && airflow users create --username fab_viewer --role Viewer --firstname Fab --lastname Viewer --email fabv@example.com --password fabvpw && exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"
env \
  AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
  AIRFLOW__API__SECRET_KEY=teams-system-harness \
  AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE= \
  AIRFLOW__API_AUTH__JWT_SECRET=teams-system-harness-secret-teams-system-harness-secret-sys \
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
  probe "$REF" fab_admin "$FAB_ADMIN"
  call "$REF" fab_admin "$FAB_ADMIN" /api/v2/plugins/importErrors
  probe "$REF" fab_viewer "$FAB_VIEWER"
  call "$REF" fab_viewer "$FAB_VIEWER" /api/v2/plugins/importErrors
} > "$TMP/ref-fab"
{
  probe "$RUST" fab_admin "$FAB_ADMIN"
  call "$RUST" fab_admin "$FAB_ADMIN" /api/v2/plugins/importErrors
  probe "$RUST" fab_viewer "$FAB_VIEWER"
  call "$RUST" fab_viewer "$FAB_VIEWER" /api/v2/plugins/importErrors
} > "$TMP/rust-fab"
diff "$TMP/ref-fab" "$TMP/rust-fab"
if grep -Eq '^GET (/api/v2/dagBundles|/ui/dagBundles/count|/api/v2/plugins/importErrors)' "$TMP/fallback-fab"; then
  echo "the FAB front door proxied native bundle/plugin reads to the original:" >&2
  cat "$TMP/fallback-fab" >&2
  exit 1
fi
echo "teams-system FAB: $(grep -c '^###' "$TMP/ref-fab") answers unchanged"
