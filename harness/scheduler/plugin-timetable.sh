#!/usr/bin/env bash
# A Dag with a timetable from a plugin, A/B: the reference scheduler and the Rust one create the
# same scheduled runs and leave the same next slot. The Rust scheduler must start one timetable
# child for all of them; its cost is printed.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
DAG=harness_plugin_timetable
PLUGIN=plugins/harness_timetable.py
DAG_FILE=dags/harness_plugin_timetable.py
TMP="$(mktemp -d)"
reload() {
  $COMPOSE restart airflow-apiserver airflow-dag-processor >/dev/null 2>&1
  $COMPOSE up -d --wait --wait-timeout 300 airflow-apiserver airflow-dag-processor >/dev/null 2>&1
}
cleanup() {
  kill_own target/debug/airflow-scheduler
  rm -rf "$TMP" "$PLUGIN" "$DAG_FILE"
  reload || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p plugins
cp harness/scheduler/fixtures/timetable_plugin.py "$PLUGIN"
cp harness/scheduler/fixtures/timetable_dag.py "$DAG_FILE"
reload

CHILD_B64=$(base64 < scripts/backfill_timetable_child.py | tr -d '\n')

# `side original|rust OUT`
side() {
  sh scripts/db-reset.sh >/dev/null
  local parsed=""
  for _ in $(seq 1 120); do
    parsed=$(P "select count(*) from dag where dag_id = '$DAG' and next_dagrun_create_after is not null")
    [ "$parsed" = "1" ] && break
    sleep 2
  done
  [ "$parsed" = "1" ] || { echo "the Dag processor did not set the first slot" >&2; exit 1; }
  $COMPOSE stop airflow-scheduler >/dev/null
  P "update dag set is_paused = false where dag_id = '$DAG'" >/dev/null
  if [ "$1" = "rust" ]; then
    RUST_API_BACKFILL_CHILD="echo start >> $TMP/starts; exec $COMPOSE exec -T airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$CHILD_B64'))\"" \
      sh scripts/run-rust-scheduler.sh > /tmp/plugin-timetable-scheduler.log 2>&1 &
  else
    $COMPOSE start airflow-scheduler >/dev/null
  fi
  local done_runs=0
  for _ in $(seq 1 120); do
    done_runs=$(P "select count(*) from dag_run where dag_id = '$DAG' and state = 'success'")
    [ "$done_runs" = "3" ] && break
    sleep 1
  done
  {
    P "select run_id, logical_date, data_interval_start, data_interval_end, run_after, run_type, state
       from dag_run where dag_id = '$DAG' order by run_after"
    P "select 'next', next_dagrun, next_dagrun_data_interval_start, next_dagrun_data_interval_end,
       next_dagrun_create_after from dag where dag_id = '$DAG'"
  } > "$2"
  kill_own target/debug/airflow-scheduler
}

side original "$TMP/original"
side rust "$TMP/rust"
cat "$TMP/original"
[ "$(grep -c '^scheduled__harness_' "$TMP/original")" = "3" ] || { echo "FAIL: the original did not create 3 runs" >&2; exit 1; }
diff "$TMP/original" "$TMP/rust" || { echo "FAIL: runs differ"; tail -40 /tmp/plugin-timetable-scheduler.log; exit 1; }
[ "$(grep -c . "$TMP/starts")" = "1" ] || { echo "FAIL: expected one child start" >&2; cat "$TMP/starts"; exit 1; }

# Cost of the child, measured where it runs: the first answer includes the Airflow import.
$COMPOSE exec -T airflow-apiserver python3 - "$CHILD_B64" <<'PY'
import base64, json, subprocess, sys, time

code = base64.b64decode(sys.argv[1]).decode()
child = subprocess.Popen(
    [sys.executable, "-c", code, "--serve"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
)
day = "2024-01-0{}T00:00:00+00:00".format
request = {
    "mode": "scheduled_run",
    "timetable": {"__type": "harness_timetable.HarnessTimetable", "__var": {"hours": 24}},
    "slot": {"next_dagrun": day(1), "data_interval_start": day(1), "data_interval_end": day(2),
             "create_after": day(2), "partition_key": None, "partition_date": None},
    "existing_run_after": None,
    "restriction": {"earliest": day(1), "latest": day(3), "catchup": True},
}
times = []
for _ in range(101):
    start = time.monotonic()
    child.stdin.write(json.dumps(request) + "\n")
    child.stdin.flush()
    answer = json.loads(child.stdout.readline())
    assert answer["run_id"].startswith("scheduled__harness_"), answer
    times.append(time.monotonic() - start)
rss = next(line.split()[1] for line in open(f"/proc/{child.pid}/status") if line.startswith("VmRSS"))
child.stdin.close()
print(f"timetable child: first answer {times[0] * 1000:.0f} ms, then {sorted(times[1:])[50] * 1000:.2f} ms median, RSS {int(rss) // 1024} MiB")
PY
echo "PASS: 3 runs of a plugin timetable match, one child"
