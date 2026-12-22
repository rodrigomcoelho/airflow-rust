#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
IDS="'01a21331-0000-7000-8000-000000000002','01a21331-0000-7000-8000-000000000003','01a21331-0000-7000-8000-000000000004','01a21331-0000-7000-8000-000000000005','01a21331-0000-7000-8000-000000000006','01a21331-0000-7000-8000-000000000007','01a21331-0000-7000-8000-000000000008','01a21331-0000-7000-8000-000000000009','01a21331-0000-7000-8000-00000000000a','01a21331-0000-7000-8000-00000000000b'"
TMP="$(mktemp -d "$(pwd)/harness/scheduler/.executor-probe.XXXXXX")"
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  rm -f /tmp/executor_probe.json
  psql_q "delete from callback where id in ($IDS)" >/dev/null 2>&1 || true
  psql_q "delete from dag where dag_id in ('c2_unusual_dag', 'c2_bad_import_dag')" >/dev/null 2>&1 || true
  rm -rf "$TMP"
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

data_for() {
  .venv/bin/python - "$1" "$2" "$3" <<'PY'
import json, sys
path, dag_id, extra = sys.argv[1], sys.argv[2], json.loads(sys.argv[3])
context = {
    "__var": {
        "dag_run": {"__var": {"dag_run_id": "probe"}, "__type": "dict"},
        "deadline": {"__var": {"id": "d"}, "__type": "dict"},
    },
    "__type": "dict",
}
kwargs = {"context": context}
kwargs.update(extra)
print(json.dumps({
    "__var": {
        "path": path,
        "executor": None,
        "dag_id": dag_id,
        "kwargs": {"__var": kwargs, "__type": "dict"},
        "kwargs_encoding": "serde",
        "prefix": "deadline_alerts",
    },
    "__type": "dict",
}))
PY
}

insert_callback() {
  local id="$1" path="$2" dag_id="$3" extra="${4:-}"
  [ -n "$extra" ] || extra='{}'
  local data
  data="$(data_for "$path" "$dag_id" "$extra")"
  psql_q "delete from callback where id = '$id'" >/dev/null
  psql_q "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, trigger_id) values ('$id', 'executor', 'import_path', \$\$${data}\$\$, 'pending', 1, now(), null)" >/dev/null
}

cat > "$TMP/callback_dag.py" <<'PY'
def dag_callback(context, value=0):
    if context.get("deadline", {}).get("id") != "d" or value != 7:
        raise RuntimeError(f"unexpected callback args: {context!r}, {value!r}")
PY
cat > "$TMP/bad_import_dag.py" <<'PY'
raise RuntimeError("import boom")
PY
psql_q "delete from dag where dag_id in ('c2_unusual_dag', 'c2_bad_import_dag')" >/dev/null
for spec in \
  "{\"dag_id\":\"c2_unusual_dag\",\"relative_fileloc\":\"callback_dag.py\",\"fileloc\":\"$TMP/callback_dag.py\"}" \
  "{\"dag_id\":\"c2_bad_import_dag\",\"relative_fileloc\":\"bad_import_dag.py\",\"fileloc\":\"$TMP/bad_import_dag.py\"}"; do
  psql_q "insert into dag select (jsonb_populate_record(d, \$\$${spec}\$\$)).* from dag d where dag_id not in ('c2_unusual_dag', 'c2_bad_import_dag') limit 1" >/dev/null
done

pkill -f "airflow-scheduler" 2>/dev/null || true
pkill -f "airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
insert_callback '01a21331-0000-7000-8000-000000000002' 'scripts.executor_callback_probe.notify' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-000000000003' 'scripts.executor_callback_probe.kwargs_only' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-000000000004' 'scripts.executor_callback_probe.make_keyword_factory' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-000000000005' 'scripts.executor_callback_probe.make_positional_factory' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-000000000006' 'scripts.executor_callback_probe.make_default_arg_factory' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-000000000007' 'unusual_prefix_c2_callback_dag.dag_callback' 'c2_unusual_dag' '{"value": 7}'
insert_callback '01a21331-0000-7000-8000-000000000008' 'unusual_prefix_c2_bad_import_dag.callback' 'c2_bad_import_dag'
insert_callback '01a21331-0000-7000-8000-000000000009' '' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-00000000000a' 'scripts.executor_callback_probe.raising' 'deadlines_probe'
insert_callback '01a21331-0000-7000-8000-00000000000b' 'scripts.executor_callback_probe.missing' 'deadlines_probe'

rm -f /tmp/executor_probe.json
(AIRFLOW__CORE__DAGS_FOLDER="$TMP" RUST_EXECUTOR_PROBE=/tmp/executor_probe.json sh scripts/run-rust-scheduler.sh > /tmp/executor-probe-scheduler.log 2>&1 &)
for _ in $(seq 1 120); do
  [ -f /tmp/executor_probe.json ] && [ "$(psql_q "select count(*) from callback where id in ($IDS) and state in ('success', 'failed')")" = "10" ] && break
  sleep 1
done
pkill -f "airflow-scheduler" 2>/dev/null || true
printf 'probe='; cat /tmp/executor_probe.json 2>/dev/null || echo missing; echo
while IFS='|' read -r id expected; do
  actual="$(psql_q "select state || '|' || coalesce(output, '-') from callback where id = '$id'")"
  [ "$actual" = "$expected" ] || {
    echo "executor callback $id: expected [$expected], got [$actual]" >&2
    exit 1
  }
  printf '%s|%s\n' "$id" "$actual"
done <<'EOF'
01a21331-0000-7000-8000-000000000002|success|-
01a21331-0000-7000-8000-000000000003|success|-
01a21331-0000-7000-8000-000000000004|success|-
01a21331-0000-7000-8000-000000000005|success|-
01a21331-0000-7000-8000-000000000006|success|-
01a21331-0000-7000-8000-000000000007|success|-
01a21331-0000-7000-8000-000000000008|failed|Callback execution failed: RuntimeError: import boom
01a21331-0000-7000-8000-000000000009|failed|Callback path not found.
01a21331-0000-7000-8000-00000000000a|failed|Callback execution failed: ValueError: boom message
01a21331-0000-7000-8000-00000000000b|failed|Callback execution failed: AttributeError: module 'scripts.executor_callback_probe' has no attribute 'missing'
EOF
[ -s /tmp/executor_probe.json ]
