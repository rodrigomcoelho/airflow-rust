#!/usr/bin/env bash
# Soak a published image under a steady load and judge the pass criteria of RELEASING.md:
#
#   AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z-rc.N \
#     bash harness/soak/run.sh <compose file of that release> <empty work dir> <minutes>
#
# Needs docker, curl, jq, openssl and python3. Uses port 8080.
set -euo pipefail

SRC="$(cd "$(dirname "$0")" && pwd)"
COMPOSE_FILE_SRC=$(realpath "$1")
mkdir -p "$2"
DIR="$(cd "$2" && pwd)"
MINUTES=$3
API=http://localhost:8080
export COMPOSE_PROJECT_NAME=soak

mkdir -p "$DIR"/stack/{dags,logs,plugins,config} "$DIR/out"
OUT="$DIR/out"
cd "$DIR/stack"
cp "$COMPOSE_FILE_SRC" docker-compose.yaml
cp "$SRC/soak.py" dags/
cat > .env <<ENV
AIRFLOW_UID=$(id -u)
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
AIRFLOW__API_AUTH__JWT_SECRET=$(openssl rand -hex 32)
AIRFLOW__CORE__LOAD_EXAMPLES=false
ENV

token() {
  curl -sf -X POST "$API/auth/token" -H 'Content-Type: application/json' \
    -d '{"username":"airflow","password":"airflow"}' | jq -r .access_token
}
api() {
  local method=$1 path=$2
  shift 2
  curl -sf -X "$method" "$API$path" -H "Authorization: Bearer $(token)" \
    -H 'Content-Type: application/json' "$@" >/dev/null
}
sql() { docker compose exec -T postgres psql -U airflow -d airflow -At -F ' | ' -c "$1"; }

docker compose up airflow-init >&2
docker compose up -d >&2
for _ in $(seq 1 180); do
  healthy=$(docker compose ps --format '{{.Health}}' | grep -cx healthy || true)
  [ "$healthy" -eq 7 ] && break
  sleep 5
done
[ "$healthy" -eq 7 ] || { echo "expected 7 healthy services, got $healthy" >&2; docker compose logs >&2; exit 1; }

api POST /api/v2/variables -d '{"key":"soak_var","value":"1"}'
DAGS="soak_etl soak_consumer soak_mapped soak_defer soak_retry soak_sensor soak_long"
for dag in $DAGS; do
  for _ in $(seq 1 60); do api GET "/api/v2/dags/$dag" && break; sleep 5; done
  api PATCH "/api/v2/dags/$dag" -d '{"is_paused":false}'
done
# The runs that unpausing creates for past intervals stay out of the window.
sleep 60

containers() {
  local ids
  ids=$(docker compose ps -aq)
  # shellcheck disable=SC2086
  docker inspect $ids --format "$1"
}

# Every 60 s: memory and restarts per service, stuck work, DB connections, log errors.
sample() {
  local last ts now s left
  last=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  while [ "$(date +%s)" -lt "$END" ]; do
    ts=$(date +%s)
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    docker stats --no-stream --format '{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}|{{.PIDs}}' |
      grep '^soak' | sed "s/^/$ts|/" >> "$OUT/mem.psv" || true
    containers "$ts|{{.Name}}|{{.RestartCount}}|{{.State.OOMKilled}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}|{{.State.StartedAt}}" >> "$OUT/containers.psv" || true
    # RSS of the processes of each service.
    for s in apiserver scheduler dag-processor triggerer worker; do
      # shellcheck disable=SC2016
      docker exec "soak-airflow-$s-1" sh -c 'for p in /proc/[0-9]*; do c=$(tr "\0" " " <$p/cmdline 2>/dev/null | cut -c1-60); r=$(awk "/VmRSS/{print \$2}" $p/status 2>/dev/null); [ -n "$r" ] && echo "${p#/proc/}|$r|$c"; done' 2>/dev/null |
        sed "s/^/$ts|$s|/" >> "$OUT/rss.psv" || true
    done
    sql "select $ts,
     (select count(*) from pg_stat_activity where datname='airflow'),
     (select count(*) from pg_stat_activity where datname='airflow' and state='idle in transaction' and now()-state_change>interval '60 s'),
     (select count(*) from task_instance where working_set and state in ('queued','scheduled') and updated_at<now()-interval '5 min'),
     (select count(*) from task_instance where working_set and state='running' and start_date<now()-interval '10 min'),
     (select count(*) from task_instance where working_set and state='deferred' and updated_at<now()-interval '7 min'),
     (select count(*) from task_instance where working_set and state in ('up_for_retry','up_for_reschedule') and updated_at<now()-interval '7 min'),
     (select count(*) from dag_run where state in ('running','queued') and run_after<now()-interval '20 min'),
     (select count(*) from task_instance where working_set and state in ('failed','upstream_failed') and dag_id like 'soak%' and coalesce(end_date,updated_at)>=to_timestamp($T0)),
     (select count(*) from dag_run where state='failed' and dag_id like 'soak%' and end_date>=to_timestamp($T0)),
     (select count(*) from task_instance where working_set and state='success' and dag_id like 'soak%'),
     (select count(*) from dag_run where state='success' and dag_id like 'soak%'),
     (select count(*) from import_error)" >> "$OUT/db.psv" 2>> "$OUT/sampler.err" || true
    docker compose logs --no-log-prefix --since "$last" --until "$now" 2>&1 |
      grep -iE 'panic|error|fatal|warn|traceback' | sed "s/^/$ts /" >> "$OUT/errors.log" || true
    last=$now
    left=$((60 - ($(date +%s) - ts)))
    [ "$left" -le 0 ] || sleep "$left"
  done
}

# Every 20 s a batch of read and write calls; one line per call: epoch method path code seconds.
load() {
  local i=0 T
  call() {
    local method=$1 path=$2
    shift 2
    curl -s -o /dev/null -m 30 -w "$(date +%s) $method $path %{http_code} %{time_total}\n" -X "$method" "$API$path" \
      -H "Authorization: Bearer $T" -H 'Content-Type: application/json' "$@" >> "$OUT/api.log" || true
  }
  while [ "$(date +%s)" -lt "$END" ]; do
    [ $((i % 30)) != 0 ] || T=$(token) || true
    call GET /api/v2/monitor/health
    call GET '/api/v2/dags?limit=50'
    call GET '/api/v2/dags/soak_etl/dagRuns?limit=25&order_by=-run_after'
    call GET '/api/v2/dags/~/dagRuns/~/taskInstances?limit=50&order_by=-start_date'
    call POST '/api/v2/dags/~/dagRuns/~/taskInstances/list' -d '{"page_limit":50,"state":["success"]}'
    call GET '/api/v2/assets/events?limit=20'
    call GET '/api/v2/eventLogs?limit=20'
    call GET /ui/dashboard/dag_stats
    call GET /api/v2/variables/soak_var
    call POST /api/v2/variables -d "{\"key\":\"tmp_$i\",\"value\":\"x\"}"
    call DELETE "/api/v2/variables/tmp_$i"
    [ $((i % 15)) != 7 ] || call POST /api/v2/dags/soak_etl/dagRuns -d "{\"dag_run_id\":\"api_$(date +%s)\",\"logical_date\":null}"
    i=$((i + 1))
    sleep 20
  done
}

T0=$(date +%s)
END=$((T0 + MINUTES * 60))
echo "$T0" > "$OUT/t0"
echo "$END" > "$OUT/end"
: > "$OUT/errors.log"
sample &
load &
wait

# The last minute is left out: its runs may not be created yet.
sql "select dag_id, count(*) from dag_run where run_type='scheduled' and run_after>=to_timestamp($T0) and run_after<to_timestamp($END-60) group by 1
  union all select 'soak_consumer', count(*) from dag_run where dag_id='soak_consumer' and state='success' and run_after>=to_timestamp($T0)" > "$OUT/schedule.psv"
docker compose logs --no-color > "$OUT/compose.log" 2>&1 || true
python3 -I "$SRC/analyze.py" "$OUT"
