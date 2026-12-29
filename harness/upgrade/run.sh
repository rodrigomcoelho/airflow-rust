#!/usr/bin/env bash
# Upgrade, roll back and upgrade again between two published releases, with the steps of
# docs/UPGRADING.md, and fail on any data mismatch, failed run or unhealthy service:
#
#   bash harness/upgrade/run.sh <old compose> <new compose> <old canary.py> <empty work dir>
#
# The compose files are release assets, so each one pins its image. Change the steps here when
# docs/UPGRADING.md changes them. Needs docker, curl, jq and openssl. Uses port 8080.
set -euo pipefail

SRC="$(cd "$(dirname "$0")" && pwd)"
OLD=$(realpath "$1")
NEW=$(realpath "$2")
CANARY=$(realpath "$3")
mkdir -p "$4"
DIR="$(cd "$4" && pwd)"
API=http://localhost:8080
export COMPOSE_PROJECT_NAME=upgrade

OUT="$DIR/out"
mkdir -p "$DIR"/stack/{dags,logs,plugins,config} "$OUT"
cd "$DIR/stack"

# The .env of the README quick start.
cat > .env <<ENV
AIRFLOW_UID=$(id -u)
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
AIRFLOW__API_AUTH__JWT_SECRET=$(openssl rand -hex 32)
AIRFLOW__CORE__LOAD_EXAMPLES=false
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=airflow
ENV
cp "$CANARY" dags/canary.py
cp "$SRC/probe.py" "$SRC/../soak/soak.py" dags/

# soak_long stays paused: 4 minutes per phase and nothing that canary does not cover.
DAGS="canary probe soak_etl soak_consumer soak_mapped soak_defer soak_retry soak_sensor"

trap 'docker compose logs --no-color > "$OUT/compose.log" 2>&1 || true' EXIT

die() {
  echo "FAIL: $*" >&2
  exit 1
}
step() { echo "== $* ($(date -u +%H:%M:%S))"; }
token() {
  curl -sf -X POST "$API/auth/token" -H 'Content-Type: application/json' \
    -d '{"username":"airflow","password":"airflow"}' | jq -r .access_token
}
api() {
  local method=$1 path=$2
  shift 2
  curl -sf -X "$method" "$API$path" -H "Authorization: Bearer $(token)" \
    -H 'Content-Type: application/json' "$@"
}
sql() { docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U airflow -d airflow -At -F ' | ' -c "$1"; }

# wait_for <seconds> <what> <command...>
wait_for() {
  local end=$(($(date +%s) + $1)) what=$2
  shift 2
  until "$@" > /dev/null 2>&1; do
    [ "$(date +%s)" -lt "$end" ] || die "timed out waiting for $what"
    sleep 5
  done
}

healthy() { [ "$(docker compose ps --format '{{.Health}}' | grep -cx healthy)" -eq 7 ]; }

# The seven services are healthy, run the image of this compose file and never restarted.
check_services() {
  wait_for 600 "7 healthy services" healthy
  local image ids
  image=$(docker compose config --format json | jq -r '.services["airflow-apiserver"].image')
  ids=$(docker compose ps -q)
  # shellcheck disable=SC2086
  [ "$(docker inspect $ids --format '{{.Config.Image}}' | grep -cxF "$image")" -eq 5 ] ||
    die "not every Airflow service runs $image"
  # shellcheck disable=SC2086
  [ "$(docker inspect $ids --format '{{.RestartCount}} {{.State.OOMKilled}}' | grep -cvx '0 false')" -eq 0 ] ||
    die "a container restarted or was OOM killed"
  echo "7 services healthy on $image"
}

# "docker compose up airflow-init   # must exit with code 0"
init() {
  docker compose up airflow-init
  [ "$(docker inspect "$(docker compose ps -aq airflow-init)" --format '{{.State.ExitCode}}')" = 0 ] ||
    die "airflow-init failed"
}

set_paused() {
  local dag
  for dag in $DAGS "$@"; do
    api PATCH "/api/v2/dags/$dag" -d "{\"is_paused\":$PAUSED}" > /dev/null || die "cannot pause or unpause $dag"
  done
}

# Step 1 of the upgrade and of the rollback: pause, then wait until no task is queued or running.
# Two reads in a row, so that a task the scheduler was just queueing is seen.
idle() {
  local q="select count(*) from task_instance where working_set and state in ('queued','running')"
  [ "$(sql "$q")" = 0 ] && sleep 5 && [ "$(sql "$q")" = 0 ]
}
drain() {
  PAUSED=true set_paused "$@"
  wait_for 600 "no queued or running task" idle
}

run_succeeded() {
  local state
  state=$(api GET "/api/v2/dags/$1/dagRuns/$2" | jq -r .state)
  [ "$state" != failed ] || die "run $2 of $1 failed"
  [ "$state" = success ]
}
finished_before() {
  [ "$(sql "select count(*) from dag_run where state in ('queued','running') and run_after<'$1'")" = 0 ]
}

# Unpause, run every Dag, and wait for those runs and for the ones left open before the switch.
exercise() {
  local phase=$1 dag since
  shift
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  for dag in $DAGS "$@"; do
    wait_for 180 "Dag $dag" api GET "/api/v2/dags/$dag"
  done
  PAUSED=false set_paused "$@"
  for dag in $DAGS "$@"; do
    api POST "/api/v2/dags/$dag/dagRuns" -d "{\"dag_run_id\":\"$phase\",\"logical_date\":null}" > /dev/null ||
      die "cannot create run $phase of $dag"
  done
  for dag in $DAGS "$@"; do
    wait_for 600 "run $phase of $dag" run_succeeded "$dag" "$phase"
  done
  wait_for 600 "the runs from before $since" finished_before "$since"
  [ "$(sql "select count(*) from dag_run where state='failed'")" = 0 ] || die "there are failed runs"
  [ "$(sql "select count(*) from task_instance where working_set and state in ('failed','upstream_failed')")" = 0 ] ||
    die "there are failed tasks"
  [ "$(sql "select count(*) from import_error")" = 0 ] || die "there are import errors"
  echo "phase $phase: every run succeeded"
}

# What no later release may lose or change. "kept" rows may only be added to; "same" rows
# must be identical. Unfinished work is left out: it goes on after the switch.
snapshot() {
  local name=$1
  {
    sql "select 'run', dag_id, run_id, state, logical_date, run_after from dag_run where state in ('success','failed')"
    sql "select 'ti', dag_id, run_id, task_id, region_index, state, try_number from task_instance where state in ('success','failed','skipped')"
    sql "select 'xcom', t.dag_id, t.run_id, t.task_id, t.region_index, x.key, md5(x.value::text)
      from xcom_v2 x join task_instance t on t.id=x.task_instance_id where t.state='success'"
    sql "select 'asset_event', id, asset_id, source_dag_id, source_run_id, source_task_id, \"timestamp\" from asset_event"
    # The logs of the finished runs that this script created.
    find ../logs -type f -path '*/run_id=phase_*' -exec cksum {} + | sed 's/^/log /'
  } | LC_ALL=C sort > "$OUT/$name.kept"
  {
    sql "select 'var', key, val, is_encrypted from variable"
    sql "select 'conn', conn_id, conn_type, host, login, password, extra from connection"
    sql "select 'pool', pool, slots from slot_pool"
    sql "select 'user', username, password, active from ab_user"
    api GET /api/v2/variables/upgrade_secret | jq -Sc .
    api GET /api/v2/connections/upgrade_conn | jq -Sc .
  } | LC_ALL=C sort > "$OUT/$name.same"
  # An empty section would compare equal to anything.
  local kind
  for kind in run ti xcom asset_event log; do
    grep -q "^${kind}[ |]" "$OUT/$name.kept" || die "snapshot $name has no $kind rows"
  done
  for kind in var conn pool user; do
    grep -q "^$kind " "$OUT/$name.same" || die "snapshot $name has no $kind rows"
  done
}

compare() {
  local lost
  lost=$(LC_ALL=C comm -23 "$OUT/$1.kept" "$OUT/$2.kept")
  [ -z "$lost" ] || die "rows of $1 missing or changed in $2:
$lost"
  diff "$OUT/$1.same" "$OUT/$2.same" || die "settings differ between $1 and $2"
  echo "$2 keeps all $(wc -l < "$OUT/$1.kept") history rows and $(wc -l < "$OUT/$1.same") settings of $1"
}

# switch <old|new> <phase>: drain, snapshot, change the compose file, snapshot, compare, run.
switch() {
  local to=$1 phase=$2
  step "$phase: pause and drain"
  drain "${ADDED[@]}"
  snapshot "$phase-before"
  # A Dag file that the version started now has never seen.
  sed "s/dag_id=\"canary\"/dag_id=\"canary_$phase\"/" "$CANARY" > "dags/canary_$phase.py"
  grep -q "canary_$phase" "dags/canary_$phase.py" || die "cannot rename the Dag of canary.py"
  step "$phase: switch to the $to compose file"
  if [ "$to" = new ]; then
    cp "$NEW" docker-compose.yaml
    init
  else
    cp "$OLD" docker-compose.yaml
  fi
  docker compose up -d
  check_services
  # The Dags are still paused, so nothing but the switch can have touched the data.
  snapshot "$phase-after"
  compare "$phase-before" "$phase-after"
  ADDED+=("canary_$phase")
  exercise "$phase" "${ADDED[@]}"
  check_services
}

step "quick start of the old release"
cp "$OLD" docker-compose.yaml
init
docker compose up -d
check_services
api POST /api/v2/variables -d '{"key":"soak_var","value":"1"}' > /dev/null
api POST /api/v2/variables -d '{"key":"upgrade_secret","value":"s3cret","description":"upgrade check"}' > /dev/null
api POST /api/v2/connections -d '{"connection_id":"upgrade_conn","conn_type":"http","host":"example.com","login":"u","password":"p4ss","extra":"{\"k\": 1}"}' > /dev/null
api POST /api/v2/pools -d '{"name":"upgrade_pool","slots":3}' > /dev/null
ADDED=()
exercise phase_old

# The empty-array expansion needs bash 4.4, which the CI runner has.
switch new phase_upgrade
switch old phase_rollback
switch new phase_reupgrade
echo "PASS: upgrade, rollback and second upgrade"
