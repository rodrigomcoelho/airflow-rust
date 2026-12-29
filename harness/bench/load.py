"""Load phases of the scale benchmark: active Dags, backlog, mapped task, run history, API latency.

Imported by bench.py once the stack is up. Everything here runs the same way on both stacks.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote, urlencode

from bench import (
    BASE_URL,
    SERVICES,
    BenchError,
    container_name,
    http_json,
    percentile,
    psql,
    run_capture,
)

CHAIN_TASKS = 5
ACTIVE_DAGS_PER_FILE = 10
BACKLOG_ACTIVE_RUNS = 16
API_CALLS = 50
IDLE_SECONDS = 30.0

HEADER = """from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
"""


def generate(dags_dir: Path, active: int, backlog: int, mapped: int) -> list[str]:
    """Write the load Dag files and return their Dag ids."""
    dag_ids: list[str] = []
    for first in range(0, active, ACTIVE_DAGS_PER_FILE):
        last = min(first + ACTIVE_DAGS_PER_FILE, active)
        (dags_dir / f"bench_active_{first:05d}.py").write_text(
            f"""{HEADER}
for index in range({first}, {last}):
    with DAG(f"bench_active_{{index:05d}}", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
        previous = None
        for step in range({CHAIN_TASKS}):
            task = BashOperator(task_id=f"step_{{step}}", bash_command="true")
            if previous:
                previous >> task
            previous = task
    globals()[dag.dag_id] = dag
"""
        )
        dag_ids.extend(f"bench_active_{i:05d}" for i in range(first, last))
    if backlog:
        (dags_dir / "bench_backlog.py").write_text(
            f"""{HEADER}
with DAG(
    "bench_backlog",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    max_active_runs={BACKLOG_ACTIVE_RUNS},
) as dag:
    BashOperator(task_id="echo", bash_command="true")
"""
        )
        dag_ids.append("bench_backlog")
    if mapped:
        (dags_dir / "bench_mapped.py").write_text(
            f"""{HEADER}
with DAG("bench_mapped", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    BashOperator.partial(task_id="mapped").expand(bash_command=["true"] * {mapped})
"""
        )
        dag_ids.append("bench_mapped")
    return dag_ids


def prepare_database(project: str) -> None:
    """Enable pg_stat_statements; the benchmark's own queries use role `bench` to stay out of it."""
    psql(
        project,
        "create extension if not exists pg_stat_statements; create role bench superuser login",
        user="airflow",
    )


def cpu_seconds(project: str) -> dict[str, float]:
    result = {}
    for service in SERVICES:
        out = run_capture(
            ["docker", "exec", container_name(project, service), "cat", "/sys/fs/cgroup/cpu.stat"],
            check=False,
        )
        for line in out.splitlines():
            if line.startswith("usage_usec "):
                result[service] = int(line.split()[1]) / 1e6
    return result


def anon_mib(project: str) -> dict[str, float]:
    result = {}
    for service in SERVICES:
        out = run_capture(
            ["docker", "exec", container_name(project, service), "cat", "/sys/fs/cgroup/memory.stat"],
            check=False,
        )
        for line in out.splitlines():
            if line.startswith("anon "):
                result[service] = round(int(line.split()[1]) / (1024 * 1024), 1)
    return result


STATEMENTS = (
    "from pg_stat_statements where userid = 'airflow'::regrole "
    "and dbid = (select oid from pg_database where datname = current_database())"
)


def statements(project: str) -> dict:
    total = psql(
        project,
        "select json_build_object('calls', coalesce(sum(calls), 0), "
        "'total_exec_ms', round(coalesce(sum(total_exec_time), 0)::numeric, 1), "
        f"'rows', coalesce(sum(rows), 0)) {STATEMENTS}",
    )
    result = json.loads(total)
    for key, order in (("top_by_time", "total_exec_time"), ("top_by_calls", "calls")):
        out = psql(
            project,
            "select coalesce(json_agg(t), '[]') from (select calls, "
            "round(total_exec_time::numeric, 1) as total_exec_ms, "
            "round(max_exec_time::numeric, 1) as max_exec_ms, rows, "
            r"left(regexp_replace(query, '\s+', ' ', 'g'), 300) as query "
            f"{STATEMENTS} order by {order} desc limit 20) t",
        )
        result[key] = json.loads(out)
    return result


@contextmanager
def measured(project: str):
    """Query statistics, CPU seconds per container and anon memory for the enclosed phase."""
    psql(project, "select pg_stat_statements_reset()")
    before = cpu_seconds(project)
    started = time.monotonic()
    result: dict = {}
    yield result
    after = cpu_seconds(project)
    result["phase_seconds"] = round(time.monotonic() - started, 3)
    result["cpu_seconds"] = {k: round(after[k] - before[k], 2) for k in after if k in before}
    result["anon_mib"] = anon_mib(project)
    result["statements"] = statements(project)


def trigger(token: str, runs: list[tuple[str, int]]) -> None:
    def one(run: tuple[str, int]) -> None:
        dag_id, index = run
        logical = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=index)
        status, body = http_json(
            "POST",
            f"/api/v2/dags/{dag_id}/dagRuns",
            {
                "dag_run_id": f"bench_load_{index}",
                "logical_date": logical.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
            token,
            timeout=120,
        )
        if status not in (200, 201):
            raise BenchError(f"could not trigger {dag_id} #{index}: {status} {body}")

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(one, runs))


def longest_transaction(project: str) -> float:
    return float(
        psql(
            project,
            "select coalesce(max(extract(epoch from clock_timestamp() - xact_start)), 0) "
            "from pg_stat_activity where usename = 'airflow' and datname = current_database()",
        )
    )


def drain(project: str, token: str, pattern: str, runs: list[tuple[str, int]], tasks: int, timeout: float) -> dict:
    """Create the runs while their Dags are paused, unpause them all at once and time the drain."""
    trigger(token, runs)
    with measured(project) as result:
        psql(project, f"update dag set is_paused = false where dag_id like '{pattern}'")
        started = time.monotonic()
        longest = 0.0
        drained = False
        while True:
            row = psql(
                project,
                f"select (select count(*) from dag_run where dag_id like '{pattern}' "
                "and state in ('success', 'failed')) || '|' || "
                f"(select count(*) from task_instance where dag_id like '{pattern}' "
                "and state = 'success')",
            )
            done_runs, success_tasks = (int(v) for v in row.split("|"))
            longest = max(longest, longest_transaction(project))
            elapsed = time.monotonic() - started
            if done_runs >= len(runs):
                drained = True
                break
            if elapsed >= timeout:
                break
            time.sleep(0.5)
    psql(project, f"update dag set is_paused = true where dag_id like '{pattern}'")
    result.update(
        {
            "runs": len(runs),
            "expected_tasks": tasks,
            "success_tasks": success_tasks,
            "timed_out": not drained,
            "drain_seconds": round(elapsed, 3),
            "tasks_per_second": round(success_tasks / elapsed, 3),
            "longest_transaction_seconds": round(longest, 3),
        }
    )
    print(f"  {pattern}: {success_tasks}/{tasks} tasks in {elapsed:.1f}s", flush=True)
    return result


def dependency_delay(project: str) -> dict:
    """Upstream end_date to downstream scheduled_dttm along the active chains."""
    out = psql(
        project,
        "select json_build_object('samples', count(*), "
        "'p50_seconds', percentile_disc(0.5) within group (order by delay), "
        "'p95_seconds', percentile_disc(0.95) within group (order by delay)) from ("
        "select extract(epoch from d.scheduled_dttm - u.end_date)::float8 as delay "
        "from task_instance u join task_instance d on d.dag_id = u.dag_id and d.run_id = u.run_id "
        "and d.task_id = 'step_' || (substr(u.task_id, 6)::int + 1) "
        "where u.dag_id like 'bench_active_%' and u.end_date is not null "
        "and d.scheduled_dttm is not null) pairs",
    )
    return json.loads(out)


def insert_history(project: str, per_dag: int) -> dict:
    """Clone one successful run (and its task instances) of every active Dag `per_dag` times."""
    seed = (
        "(select distinct on (dag_id) * from dag_run where dag_id like 'bench_active_%' "
        "and run_id like 'bench_load_%' and state = 'success' order by dag_id, id) s "
        f"cross join generate_series(1, {per_dag}) n"
    )
    shifted = ", ".join(
        f"'{column}', s.{column} - n * interval '1 day'"
        for column in ("logical_date", "run_after", "queued_at", "start_date", "end_date")
    )
    started = time.monotonic()
    psql(
        project,
        "insert into dag_run select (jsonb_populate_record(null::dag_run, to_jsonb(s) || "
        "jsonb_build_object('id', nextval(pg_get_serial_sequence('dag_run', 'id')), "
        f"'run_id', 'bench_hist_' || n, {shifted}))).* from {seed}",
        timeout=3600,
    )
    # Bulk setup only, reset before anything is measured: the default 1 GB of WAL checkpoints
    # without end while millions of rows go in.
    psql(project, "alter system set max_wal_size = '8GB'")
    psql(project, "select pg_reload_conf()")
    # Time-ordered ids, as Airflow's own uuid7: random ones scatter the primary key writes.
    task_id = (
        "(lpad(to_hex((extract(epoch from clock_timestamp()) * 1000)::bigint), 12, '0') || "
        "substr(replace(gen_random_uuid()::text, '-', ''), 13))::uuid"
    )
    psql(
        project,
        "insert into task_instance select (jsonb_populate_record(null::task_instance, "
        f"to_jsonb(t) || jsonb_build_object('id', {task_id}, "
        "'run_id', 'bench_hist_' || n))).* "
        f"from {seed} join task_instance t on t.dag_id = s.dag_id and t.run_id = s.run_id",
        timeout=14400,
    )
    psql(project, "alter system reset max_wal_size")
    psql(project, "select pg_reload_conf()")
    psql(project, "checkpoint", timeout=3600)
    psql(project, "analyze", timeout=3600)
    counts = psql(
        project,
        "select (select count(*) from dag_run) || '|' || (select count(*) from task_instance)",
    )
    runs, tasks = (int(v) for v in counts.split("|"))
    return {
        "runs_per_dag": per_dag,
        "dag_run_rows": runs,
        "task_instance_rows": tasks,
        "insert_seconds": round(time.monotonic() - started, 1),
    }


def api_requests(stack: str, dag_id: str, run_ids: list[str]) -> dict[str, str]:
    """The same pages on both stacks: the React UI routes on the reference, the Rust UI's on Rust."""
    home = {"limit": 50, "dag_runs_limit": 14}
    since = {"start_date": "2000-01-01T00:00:00Z"}
    runs = urlencode([("run_ids", run_id) for run_id in run_ids])
    paths = {"dags": "/api/v2/dags?limit=50"}
    if stack == "reference":
        paths["home"] = f"/ui/dags?{urlencode(home)}"
        paths["grid_runs"] = f"/ui/grid/runs/{dag_id}?limit=25"
        paths["grid_tasks"] = f"/ui/grid/ti_summaries/{dag_id}?{runs}"
        paths["dashboard"] = f"/ui/dashboard/historical_metrics_data?{urlencode(since)}"
    else:
        # Server functions take the page's query string as one encoded `query` parameter.
        paths["home"] = f"/ui/api/dags?query={quote(urlencode(home), safe='')}"
        paths["grid_runs"] = f"/ui/api/grid/runs/{dag_id}?query={quote('limit=25', safe='')}"
        paths["grid_tasks"] = f"/ui/api/grid/ti_summaries/{dag_id}?{runs}"
        paths["dashboard"] = (
            f"/ui/api/dashboard/historical_metrics?query={quote(urlencode(since), safe='')}"
        )
    return paths


def api_latency(token: str, paths: dict[str, str]) -> dict:
    result = {}
    for name, path in paths.items():
        request = urllib.request.Request(BASE_URL + path, headers={"Authorization": f"Bearer {token}"})
        times: list[float] = []
        errors: list[str] = []
        size = 0
        for _ in range(API_CALLS):
            started = time.monotonic()
            try:
                with urllib.request.urlopen(request, timeout=120) as response:
                    size = len(response.read())
                times.append((time.monotonic() - started) * 1000)
            except (urllib.error.URLError, TimeoutError) as exc:
                errors.append(str(exc))
        result[name] = {
            "path": path[:200],
            "ok": len(times),
            "errors": len(errors),
            "first_error": errors[0] if errors else None,
            "response_bytes": size,
            "p50_ms": round(percentile(times, 50), 1) if times else None,
            "p95_ms": round(percentile(times, 95), 1) if times else None,
        }
    return result


def run(stack: str, project: str, token: str, args, result: dict) -> None:
    """Fill `result` phase by phase, so a failure keeps the phases already measured."""
    if args.active_dags:
        runs = [(f"bench_active_{i:05d}", i) for i in range(args.active_dags)]
        result["active"] = drain(
            project, token, "bench_active_%", runs, len(runs) * CHAIN_TASKS, args.load_timeout
        )
        result["active"]["dependency_delay"] = dependency_delay(project)
    if args.backlog:
        runs = [("bench_backlog", i) for i in range(args.backlog)]
        result["backlog"] = drain(
            project, token, "bench_backlog", runs, args.backlog, args.load_timeout
        )
    if args.mapped:
        result["mapped"] = drain(
            project, token, "bench_mapped", [("bench_mapped", 0)], args.mapped, args.load_timeout
        )
    if not args.active_dags:
        return
    if args.history:
        result["history"] = insert_history(project, args.history)
    with measured(project) as idle:
        time.sleep(IDLE_SECONDS)
    result["idle"] = idle
    dag_id = "bench_active_00000"
    run_ids = psql(
        project,
        f"select run_id from dag_run where dag_id = '{dag_id}' order by run_after desc limit 25",
    ).splitlines()
    with measured(project) as api:
        api["requests"] = api_latency(token, api_requests(stack, dag_id, run_ids))
    result["api"] = api


def markdown(stacks: dict) -> list[str]:
    loads = {name: stacks[name].get("load") for name in ("reference", "rust") if name in stacks}
    loads = {name: load for name, load in loads.items() if load}
    if not loads:
        return []

    def show(value) -> str:
        return "n/a" if value is None else str(value)

    lines = [
        "#### Load",
        "",
        "| Stack | Phase | Tasks | Drain (s) | Tasks/s | Dependency delay p95 (s) | "
        "Longest transaction (s) | Scheduler CPU (s) | Postgres CPU (s) | Statements | "
        "Statement time (ms) |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for stack, load in loads.items():
        for name in ("active", "backlog", "mapped", "idle", "api"):
            phase = load.get(name)
            if not phase:
                continue
            tasks = (
                f"{phase['success_tasks']}/{phase['expected_tasks']}" if "runs" in phase else "-"
            )
            drain_text = show(phase.get("drain_seconds", phase["phase_seconds"]))
            if phase.get("timed_out"):
                drain_text = f"timeout >{drain_text}"
            lines.append(
                f"| {stack} | {name} | {tasks} | {drain_text} |"
                f" {show(phase.get('tasks_per_second'))} |"
                f" {show(phase.get('dependency_delay', {}).get('p95_seconds'))} |"
                f" {show(phase.get('longest_transaction_seconds'))} |"
                f" {show(phase['cpu_seconds'].get('airflow-scheduler'))} |"
                f" {show(phase['cpu_seconds'].get('postgres'))} |"
                f" {phase['statements']['calls']} | {phase['statements']['total_exec_ms']} |"
            )
    api = {stack: load["api"]["requests"] for stack, load in loads.items() if "api" in load}
    if api:
        history = next((v["history"] for v in loads.values() if "history" in v), None)
        rows = f"{history['dag_run_rows']} runs" if history else "no inserted history"
        lines += [
            "",
            f"API latency, {API_CALLS} sequential calls, {rows} (ms):",
            "",
            "| Stack | Request | p50 | p95 | Errors | Bytes |",
            "| --- | --- | ---: | ---: | ---: | ---: |",
        ]
        for stack, requests in api.items():
            for name, r in requests.items():
                lines.append(
                    f"| {stack} | {name} | {show(r['p50_ms'])} | {show(r['p95_ms'])} |"
                    f" {r['errors']} | {r['response_bytes']} |"
                )
    for stack, load in loads.items():
        if load.get("error"):
            lines += ["", f"**{stack}: load phases stopped early:** {load['error'][:500]}"]
    lines.append("")
    return lines
