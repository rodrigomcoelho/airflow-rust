#!/usr/bin/env bash
# Dag run listener hooks of the scheduler, A/B: a run that succeeds, one whose task fails and one
# that times out, under the reference scheduler and under the Rust one. A listener plugin records
# what it was given and changes a run. The cost of the Rust scheduler's listener child is printed.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
A() { $COMPOSE exec -T airflow-apiserver airflow "$@" < /dev/null >/dev/null; }
PLUGIN=plugins/harness_run_listener.py
DAG_FILE=dags/harness_run_listeners.py
RECORD=logs/harness_run_listener.jsonl
TMP="$(mktemp -d)"
reload() {
  $COMPOSE restart airflow-apiserver airflow-dag-processor >/dev/null 2>&1
  $COMPOSE up -d --wait --wait-timeout 300 airflow-apiserver airflow-dag-processor airflow-worker >/dev/null 2>&1
}
cleanup() {
  kill_own target/debug/airflow-scheduler
  rm -rf "$TMP" "$PLUGIN" "$DAG_FILE" "$RECORD"
  reload || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p plugins logs
cp harness/scheduler/fixtures/run_listener_plugin.py "$PLUGIN"
cp harness/scheduler/fixtures/run_listener_dags.py "$DAG_FILE"
: > "$RECORD"
chmod 666 "$RECORD"
reload

CHILD_B64=$(base64 < scripts/listener_child.py | tr -d '\n')

# `side original|rust OUT`
side() {
  sh scripts/db-reset.sh >/dev/null
  local parsed=""
  for _ in $(seq 1 120); do
    parsed=$(P "select count(*) from dag where dag_id like 'harness_listener_%'")
    [ "$parsed" = "3" ] && break
    sleep 2
  done
  [ "$parsed" = "3" ] || { echo "the Dags were not parsed" >&2; exit 1; }
  $COMPOSE stop airflow-scheduler >/dev/null
  A pools set harness_closed 0 closed
  : > "$RECORD"
  local dag
  for dag in ok fail timeout; do
    A dags unpause "harness_listener_$dag"
    A dags trigger "harness_listener_$dag" --run-id r1
  done
  if [ "$1" = "rust" ]; then
    RUST_API_LISTENER_CHILD="exec $COMPOSE exec -T airflow-apiserver python3 -c \"import base64;exec(base64.b64decode('$CHILD_B64'))\"" \
      sh scripts/run-rust-scheduler.sh > /tmp/run-listeners-scheduler.log 2>&1 &
  else
    $COMPOSE start airflow-scheduler >/dev/null
  fi
  local finished=0
  for _ in $(seq 1 120); do
    finished=$(P "select count(*) from dag_run where dag_id like 'harness_listener_%' and state in ('success', 'failed')")
    [ "$finished" = "3" ] && break
    sleep 1
  done
  # The last hook runs after the commit that finished its run.
  sleep 10
  {
    sort "$RECORD"
    P "select d.dag_id, d.state, n.content from dag_run d left join dag_run_note n on n.dag_run_id = d.id
       where d.dag_id like 'harness_listener_%' order by 1"
  } > "$2"
  kill_own target/debug/airflow-scheduler
}

side original "$TMP/original"
side rust "$TMP/rust"
cat "$TMP/original"
[ "$(grep -c '"hook"' "$TMP/original")" = "6" ] || { echo "FAIL: the original did not record 6 hooks" >&2; exit 1; }
diff "$TMP/original" "$TMP/rust" || { echo "FAIL: listeners differ"; tail -40 /tmp/run-listeners-scheduler.log; exit 1; }

# Cost of the child, measured where it runs: the first answer includes the Airflow import.
run_id=$(P "select id from dag_run where dag_id = 'harness_listener_ok'")
$COMPOSE exec -T airflow-apiserver python3 - "$CHILD_B64" "$run_id" <<'PY'
import base64, json, subprocess, sys, time

code, run = base64.b64decode(sys.argv[1]).decode(), int(sys.argv[2])
start = time.monotonic()
child = subprocess.Popen(
    [sys.executable, "-c", code], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
    stderr=subprocess.DEVNULL, text=True,
)


def ask(request):
    child.stdin.write(json.dumps(request) + "\n")
    child.stdin.flush()
    return json.loads(child.stdout.readline())


assert ask({"probe": True}) == {"dag_run_listeners": True}
probe = time.monotonic() - start
times = []
for _ in range(101):
    start = time.monotonic()
    ask({"dag_run": run, "state": "running", "msg": "started", "task_instances": []})
    times.append(time.monotonic() - start)
rss = next(line.split()[1] for line in open(f"/proc/{child.pid}/status") if line.startswith("VmRSS"))
child.stdin.close()
print(
    f"listener child: probe {probe * 1000:.0f} ms, first hook {times[0] * 1000:.0f} ms, "
    f"then {sorted(times[1:])[50] * 1000:.2f} ms median, RSS {int(rss) // 1024} MiB"
)
PY
echo "PASS: the Dag run hooks match"
