#!/usr/bin/env python3
"""Local scale benchmark: Apache Airflow 3.4.1 reference stack vs the Rust stack.

Stdlib only. Run from the repository root with:

    bash harness/bench/run.sh --dags 120

Both stacks run sequentially in isolated compose projects with the same generated Dag files,
Postgres 16 and Redis 7.2. Results are written as JSON plus markdown under harness/bench/results/
and the temporary work tree, containers, volumes and bench image tag are removed on exit.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
BENCH_DIR = REPO / "harness" / "bench"
PROJECTS = {"reference": "airflow-bench-original", "rust": "airflow-bench-rust"}
BENCH_IMAGE = "rust-airflow:bench"
SERVICES = (
    "postgres",
    "redis",
    "airflow-apiserver",
    "airflow-scheduler",
    "airflow-dag-processor",
    "airflow-worker",
    "airflow-triggerer",
)
BASE_URL = "http://127.0.0.1:18080"
SLOW_SECONDS = 2.0
STEADY_SAMPLES = 10
QUEUE_SAMPLE_INTERVAL = 0.5
PEAK_SAMPLE_INTERVAL = 2.0


class BenchError(RuntimeError):
    pass


def container_name(project: str, service: str) -> str:
    return f"{project}-{service}-1"


def compose_cmd(project: str, stack: str, env_file: Path) -> list[str]:
    files = (
        ["compose.reference.yaml", "harness/bench/compose.bench.yaml"]
        if stack == "reference"
        else [
            "docker-compose.yaml",
            "compose.build.yaml",
            "harness/bench/compose.rust.yaml",
            "harness/bench/compose.bench.yaml",
        ]
    )
    cmd = ["docker", "compose", "-p", project, "--env-file", str(env_file)]
    for name in files:
        cmd += ["-f", str(REPO / name)]
    return cmd


def tail_file(path: Path, lines: int = 30) -> str:
    try:
        text = path.read_text(errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(text[-lines:])


def run_logged(
    cmd: list[str],
    log_path: Path,
    *,
    timeout: float | None = None,
    env: dict | None = None,
) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with open(log_path, "ab") as log:
        log.write(("\n$ " + " ".join(cmd) + "\n").encode())
        log.flush()
        try:
            proc = subprocess.run(
                cmd, stdout=log, stderr=subprocess.STDOUT, timeout=timeout, env=env
            )
        except subprocess.TimeoutExpired as exc:
            raise BenchError(f"{' '.join(cmd[:4])}... timed out after {timeout}s") from exc
    if proc.returncode != 0:
        raise BenchError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n{tail_file(log_path)}"
        )


def run_capture(cmd: list[str], *, timeout: float = 30, check: bool = True) -> str:
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        if check:
            raise BenchError(f"command timed out: {' '.join(cmd)}") from exc
        return ""
    if check and proc.returncode != 0:
        raise BenchError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n{proc.stderr.strip()}"
        )
    return proc.stdout


def compose(
    project: str,
    stack: str,
    env_file: Path,
    args: list[str],
    log_path: Path,
    *,
    timeout: float | None = None,
    env: dict | None = None,
) -> None:
    full_env = os.environ.copy()
    full_env["ENV_FILE_PATH"] = str(env_file)
    if env:
        full_env.update(env)
    run_logged(
        compose_cmd(project, stack, env_file) + args,
        log_path,
        timeout=timeout,
        env=full_env,
    )


def compose_popen(
    project: str, stack: str, env_file: Path, args: list[str], log_path: Path
) -> subprocess.Popen:
    full_env = os.environ.copy()
    full_env["ENV_FILE_PATH"] = str(env_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log = open(log_path, "ab")
    log.write(("\n$ " + " ".join(args) + "\n").encode())
    log.flush()
    proc = subprocess.Popen(
        compose_cmd(project, stack, env_file) + args,
        stdout=log,
        stderr=subprocess.STDOUT,
        env=full_env,
    )
    proc._bench_log = log  # keep the handle open until wait
    return proc


def wait_popen(proc: subprocess.Popen, log_path: Path, timeout: float) -> None:
    try:
        code = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise BenchError(f"compose command timed out; see {log_path}") from exc
    finally:
        log = getattr(proc, "_bench_log", None)
        if log:
            log.close()
    if code != 0:
        raise BenchError(f"compose command failed ({code}):\n{tail_file(log_path)}")


def psql(project: str, sql: str, *, timeout: float = 60, user: str = "bench") -> str:
    c = container_name(project, "postgres")
    out = run_capture(
        [
            "docker", "exec", c, "psql", "-U", user, "-d", "airflow",
            "-v", "ON_ERROR_STOP=1", "-X", "-q", "-A", "-t", "-c", sql,
        ],
        timeout=timeout,
    )
    return out.strip()


def redis_llen(project: str, key: str = "default") -> int | None:
    c = container_name(project, "redis")
    try:
        out = run_capture(["docker", "exec", c, "redis-cli", "--raw", "LLEN", key], timeout=10)
        return int(out.strip().splitlines()[-1])
    except Exception:
        return None


def health_status(project: str, service: str) -> str:
    c = container_name(project, service)
    try:
        out = run_capture(
            [
                "docker",
                "inspect",
                "--format",
                "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}",
                c,
            ],
            timeout=10,
            check=False,
        )
        return out.strip()
    except BenchError:
        return "missing"


def wait_healthy(project: str, services: tuple[str, ...], timeout: float) -> None:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = {s: health_status(project, s) for s in services}
        if all(v == "healthy" for v in last.values()):
            return
        time.sleep(1.0)
    raise BenchError(f"services did not become healthy: {last}")


def mem_to_mib(text: str) -> float:
    match = re.match(r"^\s*([0-9.]+)\s*([A-Za-z]+)\s*$", text)
    if not match:
        return float("nan")
    value = float(match.group(1))
    units = {
        "B": 1.0 / (1024 * 1024),
        "KiB": 1.0 / 1024,
        "MiB": 1.0,
        "GiB": 1024.0,
        "TiB": 1024.0 * 1024.0,
        "kB": 1.0 / 1024,
        "MB": 1000.0 * 1000.0 / (1024 * 1024),
        "GB": 1000.0 * 1000.0 * 1000.0 / (1024 * 1024 * 1024),
    }
    factor = units.get(match.group(2))
    return value * factor if factor is not None else float("nan")


def sample_docker_stats(project: str) -> dict[str, dict[str, float]]:
    fmt = "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"
    try:
        out = run_capture(
            ["docker", "stats", "--no-stream", "--format", fmt], timeout=30, check=False
        )
    except BenchError:
        return {}
    prefix = project + "-"
    result = {}
    for line in out.splitlines():
        parts = line.strip().split("|")
        if len(parts) != 3:
            continue
        name, cpu, mem = parts
        if not name.startswith(prefix):
            continue
        service = name[len(prefix) :].rsplit("-", 1)[0]
        try:
            cpu_pct = float(cpu.strip().rstrip("%"))
        except ValueError:
            cpu_pct = 0.0
        result[service] = {
            "cpu_percent": cpu_pct,
            "rss_mib": mem_to_mib(mem.split("/")[0]),
        }
    return result


class PeakSampler(threading.Thread):
    """Sample docker stats for the whole run to capture peak RSS/CPU."""

    def __init__(self, project: str):
        super().__init__(daemon=True)
        self.project = project
        self.stop_event = threading.Event()
        self.peak_rss: dict[str, float] = {}
        self.peak_cpu: dict[str, float] = {}
        self.samples = 0

    def run(self) -> None:
        while not self.stop_event.is_set():
            started = time.monotonic()
            stats = sample_docker_stats(self.project)
            if stats:
                self.samples += 1
                for service, values in stats.items():
                    self.peak_rss[service] = max(
                        self.peak_rss.get(service, 0.0), values["rss_mib"]
                    )
                    self.peak_cpu[service] = max(
                        self.peak_cpu.get(service, 0.0), values["cpu_percent"]
                    )
            elapsed = time.monotonic() - started
            self.stop_event.wait(max(0.1, PEAK_SAMPLE_INTERVAL - elapsed))

    def stop(self) -> None:
        self.stop_event.set()
        self.join(timeout=60)


def dag_template_simple(dag_id: str, index: int, revision: int = 0) -> str:
    return f'''"""Scale benchmark DAG: simple static Dag."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="{dag_id}",
    description="bench simple {index:04d} revision {revision}",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bench", "simple"],
) as dag:
    BashOperator(task_id="echo", bash_command="true # rev {revision}")
'''


def dag_template_group(dag_id: str, index: int) -> str:
    return f'''"""Scale benchmark DAG: TaskGroup with mapped tasks."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup

with DAG(
    dag_id="{dag_id}",
    description="bench group/mapped {index:04d}",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bench", "group"],
) as dag:
    with TaskGroup("work") as work:
        BashOperator(task_id="left", bash_command="true")
        BashOperator(task_id="right", bash_command="true")
    mapped = BashOperator.partial(task_id="mapped").expand(
        bash_command=["true", "echo 2", "echo 3"]
    )
    work >> mapped
'''


def dag_template_slow(dag_id: str, index: int) -> str:
    return f'''"""Scale benchmark DAG: slow top-level import (simulated user code)."""

import time
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

time.sleep({SLOW_SECONDS})

with DAG(
    dag_id="{dag_id}",
    description="bench slow import {index:04d}",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bench", "slow"],
) as dag:
    BashOperator(task_id="echo", bash_command="true")
'''


def dag_template_loop(loop_dags: int) -> str:
    return f'''"""Scale benchmark DAG: one file generating many Dags in a loop."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

for index in range({loop_dags}):
    with DAG(
        dag_id=f"bench_loop_{{index:03d}}",
        description=f"bench loop {{index}}",
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["bench", "loop"],
    ) as dag:
        BashOperator(task_id="echo", bash_command="true")
    globals()[f"bench_loop_{{index:03d}}"] = dag
'''


def dag_template_wide(wide_tasks: int) -> str:
    return f'''"""Scale benchmark DAG: wide no-op Dag for scheduling throughput."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="bench_wide",
    description="bench wide no-op Dag",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_tasks=64,
    max_active_runs=64,
    tags=["bench", "wide"],
) as dag:
    for index in range({wide_tasks}):
        BashOperator(task_id=f"task_{{index:02d}}", bash_command="true")
'''


def generate_dags(dags_dir: Path, n: int, wide_tasks: int) -> dict:
    if n < 10:
        raise BenchError("--dags must be at least 10")
    loop_dags = max(4, n // 5)
    slow_files = 4
    group_files = max(1, (n - 1 - slow_files - 1) // 4)
    simple_files = n - 1 - 1 - slow_files - group_files
    if simple_files < 1:
        raise BenchError("--dags too small for the mix")
    dags_dir.mkdir(parents=True, exist_ok=True)
    dag_ids: list[str] = []

    for i in range(simple_files):
        dag_id = f"bench_simple_{i:04d}"
        (dags_dir / f"{dag_id}.py").write_text(dag_template_simple(dag_id, i))
        dag_ids.append(dag_id)
    for i in range(group_files):
        dag_id = f"bench_group_{i:04d}"
        (dags_dir / f"{dag_id}.py").write_text(dag_template_group(dag_id, i))
        dag_ids.append(dag_id)
    for i in range(slow_files):
        dag_id = f"bench_slow_{i:04d}"
        (dags_dir / f"{dag_id}.py").write_text(dag_template_slow(dag_id, i))
        dag_ids.append(dag_id)
    (dags_dir / "bench_loop.py").write_text(dag_template_loop(loop_dags))
    dag_ids.extend(f"bench_loop_{i:03d}" for i in range(loop_dags))
    (dags_dir / "bench_wide.py").write_text(dag_template_wide(wide_tasks))
    dag_ids.append("bench_wide")

    if len(dag_ids) != len(set(dag_ids)):
        raise BenchError("generator produced duplicate dag ids")
    return {
        "files": n,
        "dags": len(dag_ids),
        "dag_ids": dag_ids,
        "loop_files": 1,
        "loop_dags": loop_dags,
        "slow_files": slow_files,
        "slow_seconds": SLOW_SECONDS,
        "group_mapped_files": group_files,
        "simple_files": simple_files,
        "wide_files": 1,
        "wide_tasks": wide_tasks,
        "edit_file": f"bench_simple_{0:04d}.py",
        "edit_dag_id": f"bench_simple_{0:04d}",
        "added_file": "bench_added.py",
        "added_dag_id": "bench_added",
    }


def build_dockerfile(work_root: Path) -> Path:
    """Patch only the cache-mount ids so this checkout has its own build cache.

    Parallel image builds otherwise share the default `/build/target` (and cargo/dx cache) mounts
    and serialize/fail on BuildKit's `sharing=locked`; the image contents are unchanged.
    """
    cache_id = hashlib.sha1(str(REPO).encode()).hexdigest()[:10]
    text = (REPO / "Dockerfile").read_text()
    for suffix, target in (
        ("registry", "/usr/local/cargo/registry"),
        ("target", "/build/target"),
        ("dx", "/root/.dx"),
    ):
        old = f"--mount=type=cache,target={target},sharing=locked"
        new = f"--mount=type=cache,id=bench-{cache_id}-{suffix},target={target},sharing=locked"
        if old not in text:
            raise BenchError(f"Dockerfile cache mount changed: expected {old!r}")
        text = text.replace(old, new)
    path = work_root / "Dockerfile.bench"
    path.write_text(text)
    return path


def write_env_file(path: Path, proj_dir: Path) -> None:
    uid = 50000 if platform.system() == "Darwin" else os.getuid()
    fernet = base64.urlsafe_b64encode(os.urandom(32)).decode()
    jwt_secret = os.urandom(32).hex()
    path.write_text(
        "\n".join(
            [
                f"AIRFLOW_UID={uid}",
                f"FERNET_KEY={fernet}",
                f"AIRFLOW__API_AUTH__JWT_SECRET={jwt_secret}",
                "AIRFLOW__API_AUTH__JWT_ISSUER=airflow",
                "_AIRFLOW_WWW_USER_USERNAME=airflow",
                "_AIRFLOW_WWW_USER_PASSWORD=airflow",
                f"AIRFLOW_PROJ_DIR={proj_dir}",
                "AIRFLOW__CORE__LOAD_EXAMPLES=false",
                "AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=2",
                "AIRFLOW__DAG_PROCESSOR__BUNDLE_REFRESH_CHECK_INTERVAL=2",
                "AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=30",
                "AIRFLOW__DAG_PROCESSOR__DAG_FILE_PROCESSOR_TIMEOUT=1800",
                "AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0",
                "",
            ]
        )
    )


def hardware_info() -> dict:
    info = {
        "platform": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "host_cpus": os.cpu_count(),
    }
    try:
        info["host_cpu_model"] = run_capture(
            ["sysctl", "-n", "machdep.cpu.brand_string"], timeout=5, check=False
        ).strip()
    except Exception:
        pass
    try:
        mem = run_capture(["sysctl", "-n", "hw.memsize"], timeout=5, check=False).strip()
        if mem:
            info["host_mem_gib"] = round(int(mem) / (1024**3), 1)
    except Exception:
        pass
    out = run_capture(
        ["docker", "info", "--format", "{{json .}}"], timeout=20, check=False
    ).strip()
    if out:
        try:
            data = json.loads(out)
            info["docker_cpus"] = data.get("NCPU")
            mem_total = data.get("MemTotal")
            if mem_total:
                info["docker_mem_gib"] = round(int(mem_total) / (1024**3), 1)
            info["docker_os"] = data.get("OperatingSystem")
            info["docker_arch"] = data.get("Architecture")
        except Exception:
            pass
    return info


def http_json(method: str, path: str, body: dict | None, token: str | None, timeout: float = 30):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(
        BASE_URL + path, data=data, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read().decode()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode(errors="replace")
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return exc.code, parsed


def login() -> str:
    deadline = time.monotonic() + 120
    last_error = ""
    while time.monotonic() < deadline:
        try:
            status, payload = http_json(
                "POST",
                "/auth/token",
                {"username": "airflow", "password": "airflow"},
                None,
                timeout=10,
            )
            if status in (200, 201) and payload.get("access_token"):
                return payload["access_token"]
            last_error = f"status={status} keys={sorted(payload)}"
        except Exception as exc:  # API can be up before the front door finishes starting
            last_error = str(exc)
        time.sleep(1.0)
    raise BenchError(f"could not log in to {BASE_URL}: {last_error}")


def version_number(project: str, dag_id: str) -> int:
    out = psql(
        project,
        f"select coalesce(max(version_number), 0) from dag_version where dag_id = '{dag_id}'",
    )
    return int(out.splitlines()[-1])


def wait_version_gt(project: str, dag_id: str, previous: int, timeout: float):
    started = time.monotonic()
    deadline = started + timeout
    while True:
        current = version_number(project, dag_id)
        if current > previous:
            return True, current
        if time.monotonic() >= deadline:
            return False, current
        time.sleep(0.1)


def wait_condition(fn, timeout: float, interval: float = 0.1):
    started = time.monotonic()
    deadline = started + timeout
    while True:
        value = fn()
        if value:
            return time.monotonic() - started, True
        if time.monotonic() >= deadline:
            return time.monotonic() - started, False
        time.sleep(interval)


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    # nearest-rank percentile
    index = max(0, min(len(ordered) - 1, int((pct / 100.0) * len(ordered) + 0.999999) - 1))
    return ordered[index]


def round_list(values: list[float], digits: int = 3) -> list[float]:
    return [round(v, digits) for v in values]


def query_run_and_ti_counts(project: str, dag_id: str, run_prefix: str = "bench_run_") -> tuple[dict, dict]:
    sql = (
        f"select 'runs|' || coalesce(state, 'none') || '|' || count(*) "
        f"from dag_run where dag_id = '{dag_id}' and run_id like '{run_prefix}%' group by state "
        "union all "
        f"select 'tis|' || coalesce(state, 'none') || '|' || count(*) "
        f"from task_instance where dag_id = '{dag_id}' group by state"
    )
    out = psql(project, sql)
    runs: dict[str, int] = {}
    tis: dict[str, int] = {}
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) != 3:
            continue
        kind, state, count = parts
        target = runs if kind == "runs" else tis
        target[state] = int(count)
    return runs, tis


TERMINAL_TASK_STATES = {"success", "failed", "upstream_failed", "skipped", "removed"}
TERMINAL_RUN_STATES = {"success", "failed"}


def aggregate_steady(samples: list[dict[str, dict[str, float]]]) -> dict[str, dict]:
    services: dict[str, list[dict[str, float]]] = {}
    for sample in samples:
        for service, values in sample.items():
            services.setdefault(service, []).append(values)
    result = {}
    for service, rows in sorted(services.items()):
        cpus = [r["cpu_percent"] for r in rows]
        rss = [r["rss_mib"] for r in rows]
        result[service] = {
            "samples": len(rows),
            "mean_cpu_percent": round(sum(cpus) / len(cpus), 3),
            "max_cpu_percent": round(max(cpus), 3),
            "mean_rss_mib": round(sum(rss) / len(rss), 2),
            "max_rss_mib": round(max(rss), 2),
        }
    return result


def wait_dag_processor_idle(project: str, timeout: float = 45.0) -> float:
    """Wait for a quiet steady window: dag-processor CPU under 2% for three samples."""
    started = time.monotonic()
    quiet = 0
    while time.monotonic() - started < timeout:
        stats = sample_docker_stats(project)
        cpu = stats.get("airflow-dag-processor", {}).get("cpu_percent", 100.0)
        if cpu <= 2.0:
            quiet += 1
            if quiet >= 3:
                break
        else:
            quiet = 0
    return time.monotonic() - started


def pin_version(
    project: str, token: str, dag_id: str, run_id: str, offset: int = 0, timeout: float = 180.0
) -> None:
    logical = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=offset)
    status, body = http_json(
        "POST",
        f"/api/v2/dags/{dag_id}/dagRuns",
        {"dag_run_id": run_id, "logical_date": logical.strftime("%Y-%m-%dT%H:%M:%SZ")},
        token,
    )
    if status not in (200, 201):
        raise BenchError(f"could not create pin run {run_id} for {dag_id}: {status} {body}")
    deadline = time.monotonic() + timeout
    row = ""
    while time.monotonic() < deadline:
        row = psql(
            project,
            f"select coalesce(dr.state, '') || '|' || "
            f"(select count(*) from task_instance ti where ti.dag_id = dr.dag_id "
            f"and ti.run_id = dr.run_id) from dag_run dr where dr.dag_id = '{dag_id}' "
            f"and dr.run_id = '{run_id}'",
        )
        if "|" in row:
            state, ti_count = row.splitlines()[-1].split("|", 1)
            if state == "success" and int(ti_count) > 0:
                return
            if state == "failed":
                raise BenchError(f"pin run {run_id} failed: {row}")
        time.sleep(0.2)
    raise BenchError(f"pin run {run_id} for {dag_id} did not succeed: {row}")


def run_stack(
    stack: str,
    args,
    work_root: Path,
    dags_template: Path,
    manifest: dict,
) -> dict:
    project = PROJECTS[stack]
    stack_dir = work_root / stack
    proj_dir = stack_dir / "proj"
    for sub in ("dags", "logs", "config", "plugins"):
        (proj_dir / sub).mkdir(parents=True, exist_ok=True)
    shutil.copytree(dags_template, proj_dir / "dags", dirs_exist_ok=True)
    env_file = stack_dir / "bench.env"
    write_env_file(env_file, proj_dir)
    logs = stack_dir / "compose.log"
    compose_logs = stack_dir / "stack.log"
    expected_dags = set(manifest["dag_ids"])
    expected_count = len(expected_dags)
    import load  # imports helpers back from this module, so not at the top

    stack_result: dict = {"stack": stack, "project": project}
    peak_sampler: PeakSampler | None = None

    try:
        # Clear any leftovers of this bench-only project.
        try:
            compose(
                project,
                stack,
                env_file,
                ["down", "-v", "--remove-orphans"],
                logs,
                timeout=120,
            )
        except BenchError:
            pass

        compose(
            project,
            stack,
            env_file,
            ["up", "-d", "--no-color", "postgres", "redis"],
            compose_logs,
            timeout=180,
        )
        wait_healthy(project, ("postgres", "redis"), 180)
        compose(
            project,
            stack,
            env_file,
            ["up", "--no-color", "airflow-init"],
            stack_dir / "init.log",
            timeout=600,
        )
        load.prepare_database(project)
        import_errors = int(psql(project, "select count(*) from import_error"))
        if import_errors:
            raise BenchError(f"unexpected import errors before parsing: {import_errors}")

        peak_sampler = PeakSampler(project)
        peak_sampler.start()
        cold_started = time.monotonic()
        up_proc = compose_popen(
            project,
            stack,
            env_file,
            [
                "up",
                "-d",
                "--no-color",
                "airflow-apiserver",
                "airflow-scheduler",
                "airflow-dag-processor",
                "airflow-worker",
                "airflow-triggerer",
            ],
            compose_logs,
        )
        cold_deadline = cold_started + args.cold_timeout
        converged = False
        last_count = 0
        last_ids: set[str] = set()
        try:
            while time.monotonic() < cold_deadline:
                if up_proc.poll() not in (None, 0):
                    break
                out = psql(
                    project,
                    "select count(distinct sd.dag_id) from serialized_dag sd "
                    "join dag_version dv on dv.id = sd.dag_version_id",
                )
                last_count = int(out.splitlines()[-1])
                if last_count >= expected_count:
                    raw_ids = psql(
                        project,
                        "select distinct sd.dag_id from serialized_dag sd "
                        "join dag_version dv on dv.id = sd.dag_version_id",
                    )
                    last_ids = {line for line in raw_ids.splitlines() if line}
                    if expected_dags <= last_ids:
                        converged = True
                        break
                time.sleep(0.1)
        finally:
            cold_seconds = time.monotonic() - cold_started
        wait_popen(up_proc, compose_logs, timeout=600)
        stack_result["cold_parse"] = {
            "seconds": round(cold_seconds, 3) if converged else None,
            "timed_out": not converged,
            "timeout_seconds": args.cold_timeout,
            "expected_dags": expected_count,
            "parsed_dags": last_count,
            "missing_dags": len(expected_dags - last_ids) if converged else None,
        }
        if not converged:
            im_errors = psql(
                project,
                "select coalesce(string_agg(filename || ':' || left(stacktrace, 300), E'\\n'), '') "
                "from import_error",
            )
            stack_result["cold_parse"]["import_errors"] = im_errors[:3000]

        require_healthy = SERVICES if converged else ("postgres", "redis", "airflow-apiserver")
        wait_healthy(project, require_healthy, 600)
        stack_result["ready_seconds"] = round(time.monotonic() - cold_started, 3)

        token = login()

        # Change latency.
        if args.skip_change:
            change = {
                "skipped": True,
                "edit": {
                    "repeats": 0,
                    "seconds": [],
                    "p50_seconds": None,
                    "p95_seconds": None,
                    "timed_out": False,
                    "skipped": True,
                },
                "add": {"seconds": None, "timed_out": False, "skipped": True},
                "delete": {"seconds": None, "timed_out": False, "skipped": True},
            }
        else:
            change: dict = {}
            edit_file = proj_dir / "dags" / manifest["edit_file"]
            edit_dag_id = manifest["edit_dag_id"]
            status, body = http_json(
                "PATCH", f"/api/v2/dags/{edit_dag_id}", {"is_paused": False}, token
            )
            if status != 200:
                raise BenchError(f"could not unpause {edit_dag_id}: {status} {body}")
            # Airflow 3.4.1 updates an unpinned dag_version in place when its hash changes; a run
            # pins the current version (task_instance.dag_version_id) so the next edit creates a new
            # dag_version row. Each observed edit is pinned before the next repeat.
            pin_version(project, token, edit_dag_id, "bench_edit_pin_0", offset=0)
            previous = version_number(project, edit_dag_id)
            edits: list[float] = []
            edit_timeout = False
            for revision in range(1, args.edit_repeats + 1):
                started = time.monotonic()
                edit_file.write_text(dag_template_simple(edit_dag_id, 0, revision=revision))
                ok, current = wait_version_gt(
                    project, edit_dag_id, previous, args.change_timeout
                )
                if not ok:
                    edit_timeout = True
                    break
                edits.append(round(time.monotonic() - started, 3))
                previous = current
                pin_version(project, token, edit_dag_id, f"bench_edit_pin_{revision}", offset=revision)
            change["edit"] = {
                "repeats": len(edits),
                "requested_repeats": args.edit_repeats,
                "timeout_seconds": args.change_timeout,
                "timed_out": edit_timeout,
                "seconds": edits,
                "p50_seconds": round(percentile(edits, 50), 3)
                if percentile(edits, 50) is not None
                else None,
                "p95_seconds": round(percentile(edits, 95), 3)
                if percentile(edits, 95) is not None
                else None,
            }

            added_path = proj_dir / "dags" / manifest["added_file"]
            added_dag_id = manifest["added_dag_id"]
            started = time.monotonic()
            added_path.write_text(dag_template_simple(added_dag_id, 9999, revision=0))
            _, add_ok = wait_condition(
                lambda: int(
                    psql(
                        project,
                        f"select count(*) from serialized_dag sd join dag_version dv "
                        f"on dv.id = sd.dag_version_id where sd.dag_id = '{added_dag_id}'",
                    ).splitlines()[-1]
                )
                > 0,
                args.change_timeout,
                interval=0.1,
            )
            add_elapsed = time.monotonic() - started
            change["add"] = {
                "seconds": round(add_elapsed, 3) if add_ok else None,
                "timed_out": not add_ok,
                "timeout_seconds": args.change_timeout,
            }

            started = time.monotonic()
            added_path.unlink()
            _, delete_ok = wait_condition(
                lambda: psql(
                    project,
                    f"select coalesce((select is_stale from dag where dag_id = '{added_dag_id}' "
                    "limit 1), false)",
                ).splitlines()[-1]
                == "t",
                args.change_timeout,
                interval=0.1,
            )
            delete_elapsed = time.monotonic() - started
            change["delete"] = {
                "seconds": round(delete_elapsed, 3) if delete_ok else None,
                "timed_out": not delete_ok,
                "timeout_seconds": args.change_timeout,
            }
        stack_result["change_latency"] = change

        # Steady resources.
        idle_wait = wait_dag_processor_idle(project, 45.0)
        steady_samples = []
        sample_window_start = time.monotonic()
        for _ in range(STEADY_SAMPLES):
            iteration = time.monotonic()
            steady_samples.append(sample_docker_stats(project))
            time.sleep(max(0.0, 1.0 - (time.monotonic() - iteration)))
        steady = aggregate_steady(steady_samples)
        dagproc_steady = steady.get("airflow-dag-processor", {})
        stack_result["resources"] = {
            "idle_wait_seconds": round(idle_wait, 3),
            "steady_window_seconds": round(time.monotonic() - sample_window_start, 3),
            "steady_samples": STEADY_SAMPLES,
            "steady": steady,
            "dag_processor": {
                "steady_cpu_percent_mean": dagproc_steady.get("mean_cpu_percent"),
                "steady_cpu_percent_max": dagproc_steady.get("max_cpu_percent"),
                "steady_rss_mib_mean": dagproc_steady.get("mean_rss_mib"),
                "steady_rss_mib_max": dagproc_steady.get("max_rss_mib"),
                "peak_rss_mib": None,
            },
            "scheduler_peak_rss_mib": None,
            "peak_rss_mib": {},
            "peak_cpu_percent": {},
        }

        # Scheduling throughput: M runs of the wide no-op Dag.
        status, body = http_json("PATCH", "/api/v2/dags/bench_wide", {"is_paused": False}, token)
        if status != 200:
            raise BenchError(f"could not unpause bench_wide: {status} {body}")
        for _ in range(60):
            status, _ = http_json("GET", "/api/v2/dags/bench_wide", None, token)
            if status == 200:
                break
            time.sleep(1.0)
        time.sleep(1.0)

        queue_samples: list[dict] = []
        sampling = threading.Event()
        sample_holder = {"t0": 0.0}

        def sample_queue():
            while not sampling.is_set():
                started_sample = time.monotonic()
                try:
                    runs, tis = query_run_and_ti_counts(project, "bench_wide")
                    llen = redis_llen(project)
                    queue_samples.append(
                        {
                            "t": round(time.monotonic() - sample_holder["t0"], 3),
                            "queued_db": tis.get("queued", 0),
                            "scheduled": tis.get("scheduled", 0),
                            "running": tis.get("running", 0),
                            "success": tis.get("success", 0),
                            "failed": sum(
                                tis.get(state, 0)
                                for state in ("failed", "upstream_failed", "skipped", "removed")
                            ),
                            "terminal_runs": sum(
                                runs.get(state, 0) for state in TERMINAL_RUN_STATES
                            ),
                            "redis_queue": llen,
                        }
                    )
                except Exception:
                    pass
                sampling.wait(max(0.05, QUEUE_SAMPLE_INTERVAL - (time.monotonic() - started_sample)))

        sampler = threading.Thread(target=sample_queue, daemon=True)
        trigger_start = time.monotonic()
        sample_holder["t0"] = trigger_start
        sampler.start()
        runs_created = 0
        trigger_errors: list[str] = []
        base_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        for i in range(args.runs):
            logical = (base_date + timedelta(seconds=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
            status, response = http_json(
                "POST",
                "/api/v2/dags/bench_wide/dagRuns",
                {"dag_run_id": f"bench_run_{i}", "logical_date": logical},
                token,
            )
            if status in (200, 201):
                runs_created += 1
            else:
                trigger_errors.append(f"run {i}: {status} {response}")
        trigger_done = time.monotonic()
        deadline = trigger_start + args.run_timeout
        final_runs: dict[str, int] = {}
        final_tis: dict[str, int] = {}
        drained = False
        while time.monotonic() < deadline:
            final_runs, final_tis = query_run_and_ti_counts(project, "bench_wide")
            terminal_runs = sum(final_runs.get(s, 0) for s in TERMINAL_RUN_STATES)
            terminal_tis = sum(final_tis.get(s, 0) for s in TERMINAL_TASK_STATES)
            if terminal_runs >= args.runs and terminal_tis >= args.runs * args.wide_tasks:
                drained = True
                break
            time.sleep(0.2)
        drain_done = time.monotonic()
        sampling.set()
        sampler.join(timeout=30)
        final_runs, final_tis = query_run_and_ti_counts(project, "bench_wide")
        elapsed = drain_done - trigger_start
        success_runs = final_runs.get("success", 0)
        failed_runs = final_runs.get("failed", 0)
        success_tasks = final_tis.get("success", 0)
        failed_tasks = sum(
            final_tis.get(s, 0)
            for s in ("failed", "upstream_failed", "skipped", "removed")
        )
        expected_tasks = args.runs * args.wide_tasks
        stack_result["scheduling"] = {
            "runs_requested": args.runs,
            "runs_created": runs_created,
            "wide_tasks": args.wide_tasks,
            "expected_task_instances": expected_tasks,
            "trigger_seconds": round(trigger_done - trigger_start, 3),
            "drain_seconds": round(elapsed, 3),
            "timed_out": not drained,
            "timeout_seconds": args.run_timeout,
            "success_runs": success_runs,
            "failed_runs": failed_runs,
            "run_success_rate": round(success_runs / args.runs, 4) if args.runs else None,
            "success_tasks": success_tasks,
            "failed_tasks": failed_tasks,
            "task_success_rate": round(success_tasks / expected_tasks, 4)
            if expected_tasks
            else None,
            "tasks_per_second": round(success_tasks / elapsed, 3) if elapsed > 0 else None,
            "peak_queued_db": max((s["queued_db"] for s in queue_samples), default=0),
            "peak_redis_queue": max(
                (s["redis_queue"] for s in queue_samples if s["redis_queue"] is not None),
                default=None,
            ),
            "final_run_states": final_runs,
            "final_task_states": final_tis,
            "trigger_errors": trigger_errors,
            "samples": queue_samples,
        }

        if args.active_dags or args.backlog or args.mapped:
            stack_result["load"] = {}
            try:
                load.run(stack, project, token, args, stack_result["load"])
            except Exception as exc:  # keep what was already measured
                print(f"ERROR in load phases: {exc}", file=sys.stderr)
                stack_result["load"]["error"] = str(exc)

        peak_sampler.stop()
        stack_result["resources"]["peak_rss_mib"] = {
            k: round(v, 2) for k, v in sorted(peak_sampler.peak_rss.items())
        }
        stack_result["resources"]["peak_cpu_percent"] = {
            k: round(v, 2) for k, v in sorted(peak_sampler.peak_cpu.items())
        }
        stack_result["resources"]["dag_processor"]["peak_rss_mib"] = round(
            peak_sampler.peak_rss.get("airflow-dag-processor", 0.0), 2
        )
        stack_result["resources"]["scheduler_peak_rss_mib"] = round(
            peak_sampler.peak_rss.get("airflow-scheduler", 0.0), 2
        )
        stack_result["resources"]["peak_sample_count"] = peak_sampler.samples
        stack_result["import_errors"] = int(psql(project, "select count(*) from import_error"))
        return stack_result
    finally:
        if peak_sampler is not None:
            peak_sampler.stop()
        if sys.exc_info()[0] is not None:
            try:
                tail = run_capture(
                    compose_cmd(project, stack, env_file) + ["logs", "--no-color", "--tail=25"],
                    timeout=30,
                    check=False,
                )
                if tail.strip():
                    sys.stderr.write(f"--- {stack} logs before cleanup ---\n{tail[-4000:]}\n")
            except Exception:
                pass
        try:
            compose(
                project,
                stack,
                env_file,
                ["down", "-v", "--remove-orphans"],
                logs,
                timeout=180,
            )
        except Exception:
            pass


def fmt(value, digits: int = 2) -> str:
    if value is None:
        return "n/a"
    return f"{value:.{digits}f}"


def fmt_bool_pct(rate) -> str:
    if rate is None:
        return "n/a"
    return f"{rate * 100:.1f}%"


def steady_others(resources: dict) -> str:
    steady = resources.get("steady", {})
    names = [
        "airflow-apiserver",
        "airflow-scheduler",
        "airflow-worker",
        "airflow-triggerer",
        "postgres",
        "redis",
    ]
    parts = []
    for name in names:
        short = name.replace("airflow-", "")
        value = steady.get(name, {}).get("mean_rss_mib")
        parts.append(f"{short} {fmt(value, 0)}")
    return ", ".join(parts)


def markdown_report(result: dict) -> str:
    args = result["args"]
    gen = result["generator"]
    hw = result["hardware"]
    lines = [
        f"### Scale benchmark — N={args['dags']} files ({gen['dags']} DAGs)",
        "",
        f"Hardware: {hw.get('platform')} {hw.get('machine')}, host {fmt(hw.get('host_mem_gib'), 1)} GiB"
        f" / {hw.get('host_cpus')} CPUs; Docker {hw.get('docker_os')} {hw.get('docker_arch')},"
        f" {hw.get('docker_cpus')} vCPU / {fmt(hw.get('docker_mem_gib'), 1)} GiB.",
        "Mix: "
        f"1 loop file ({gen['loop_dags']} DAGs), {gen['slow_files']} slow-import files"
        f" ({gen['slow_seconds']}s), {gen['group_mapped_files']} TaskGroup/mapped files,"
        f" {gen['wide_files']} wide no-op DAG ({gen['wide_tasks']} tasks),"
        f" {gen['simple_files']} simple static DAG files.",
        "Bench config (both stacks): LOAD_EXAMPLES=false, refresh_interval=2s,"
        " bundle_refresh_check_interval=2s, min_serialized_dag_update_interval=0,"
        " min_file_process_interval=30s, dag_file_processor_timeout=1800s.",
        "",
        "#### Cold parse and change latency",
        "",
        "| Stack | Cold parse (s) | Edit p50 (s) | Edit p95 (s) | Add file (s) | Delete file (s) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    def change_text(entry: dict, key: str = "seconds") -> str:
        if entry.get("skipped"):
            return "skipped"
        if entry.get("timed_out"):
            return "timeout"
        return fmt(entry.get(key))

    for stack in ("reference", "rust"):
        if stack not in result["stacks"]:
            continue
        data = result["stacks"][stack]
        cold = data["cold_parse"]
        cold_text = fmt(cold["seconds"]) if not cold["timed_out"] else (
            f"timeout >{cold['timeout_seconds']}"
        )
        change = data["change_latency"]
        edit = change["edit"]
        lines.append(
            f"| {stack} | {cold_text} | {change_text(edit, 'p50_seconds')} |"
            f" {change_text(edit, 'p95_seconds')} | {change_text(change['add'])} |"
            f" {change_text(change['delete'])} |"
        )

    lines += [
        "",
        "#### Steady resources and peak RSS",
        "",
        "| Stack | DagProc steady CPU (%) | DagProc steady RSS (MiB) | DagProc peak RSS (MiB) | Scheduler peak RSS (MiB) | Other services steady RSS (MiB) |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for stack in ("reference", "rust"):
        if stack not in result["stacks"]:
            continue
        data = result["stacks"][stack]
        res = data["resources"]
        dp = res["dag_processor"]
        lines.append(
            f"| {stack} | {fmt(dp['steady_cpu_percent_mean'])} |"
            f" {fmt(dp['steady_rss_mib_mean'])} | {fmt(dp['peak_rss_mib'])} |"
            f" {fmt(res['scheduler_peak_rss_mib'])} | {steady_others(res)} |"
        )

    lines += [
        "",
        "#### Scheduling throughput (wide no-op DAG)",
        "",
        "| Stack | Runs success | Tasks success | Tasks/s | Drain (s) | Peak queued DB | Peak Redis queue |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for stack in ("reference", "rust"):
        if stack not in result["stacks"]:
            continue
        sched = result["stacks"][stack]["scheduling"]
        lines.append(
            f"| {stack} | {sched['success_runs']}/{sched['runs_created']}"
            f" ({fmt_bool_pct(sched['run_success_rate'])}) |"
            f" {sched['success_tasks']}/{sched['expected_task_instances']}"
            f" ({fmt_bool_pct(sched['task_success_rate'])}) |"
            f" {fmt(sched['tasks_per_second'])} | {fmt(sched['drain_seconds'])} |"
            f" {sched['peak_queued_db']} |"
            f" {sched['peak_redis_queue'] if sched['peak_redis_queue'] is not None else 'n/a'} |"
        )

    # Queue length over time: compact nearest-sample points, at most 12 columns.
    max_samples = 0
    for stack in ("reference", "rust"):
        if stack in result["stacks"]:
            max_samples = max(max_samples, len(result["stacks"][stack]["scheduling"]["samples"]))
    if max_samples:
        lines += ["", "Queue length over time (queued task instances in DB at each sampled second):", ""]
        header = "| Stack | " + " | ".join(f"t={i}s" for i in range(min(max_samples, 15))) + " |"
        lines += [header, "| --- | " + " | ".join("---:" for _ in range(min(max_samples, 15))) + " |"]
        for stack in ("reference", "rust"):
            if stack not in result["stacks"]:
                continue
            samples = result["stacks"][stack]["scheduling"]["samples"]
            cells = []
            for second in range(min(max_samples, 15)):
                target = second + 0.5
                best = min(
                    samples,
                    key=lambda s: abs(s["t"] - target),
                ) if samples else None
                cells.append(str(best["queued_db"]) if best else "n/a")
            lines.append(f"| {stack} | " + " | ".join(cells) + " |")
    lines.append("")
    import load

    lines += load.markdown(result["stacks"])
    return "\n".join(lines)


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dags", type=int, default=120, help="number of generated Dag files")
    parser.add_argument("--edit-repeats", type=int, default=10)
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--wide-tasks", type=int, default=24)
    parser.add_argument("--cold-timeout", type=float, default=900.0)
    parser.add_argument("--change-timeout", type=float, default=240.0)
    parser.add_argument("--run-timeout", type=float, default=300.0)
    parser.add_argument(
        "--out",
        default=str(BENCH_DIR / "results"),
        help="directory for the JSON and markdown results",
    )
    parser.add_argument(
        "--build-only",
        action="store_true",
        help="build the rust-airflow:bench image from this checkout and exit",
    )
    parser.add_argument(
        "--clean-image",
        action="store_true",
        help="also remove the rust-airflow:bench tag after the measurement run",
    )
    parser.add_argument(
        "--skip-change",
        action="store_true",
        help="skip the edit/add/delete change-latency phase (records skipped)",
    )
    parser.add_argument(
        "--stack",
        choices=["all", "reference", "rust"],
        default="all",
        help="run one stack only (writes a partial result; use --combine for the full table)",
    )
    parser.add_argument(
        "--combine",
        nargs="+",
        default=None,
        help="combine partial per-stack result JSON files into one result and markdown table",
    )
    parser.add_argument(
        "--keep-work",
        action="store_true",
        help="keep the work directory (generated Dags and per-service logs) after the run",
    )
    parser.add_argument(
        "--active-dags",
        type=int,
        default=0,
        help="load mode: this many Dags, each one run of a 5-task chain, all started at once",
    )
    parser.add_argument(
        "--backlog", type=int, default=0, help="queued runs of one Dag with max_active_runs=16"
    )
    parser.add_argument("--mapped", type=int, default=0, help="size of one mapped task")
    parser.add_argument(
        "--history",
        type=int,
        default=0,
        help="finished runs per active Dag inserted before the API latency phase",
    )
    parser.add_argument("--load-timeout", type=float, default=1800.0)
    args = parser.parse_args()
    if args.history and not args.active_dags:
        parser.error("--history needs --active-dags")
    return args


def image_exists() -> bool:
    try:
        subprocess.run(
            ["docker", "image", "inspect", BENCH_IMAGE],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=20,
            check=True,
        )
        return True
    except Exception:
        return False


def build_image() -> None:
    build_root = BENCH_DIR / f".work-build-{time.time_ns()}"
    build_root.mkdir(parents=True, exist_ok=True)
    try:
        dockerfile = build_dockerfile(build_root)
        build_log = build_root / "build.log"
        started = time.monotonic()
        print(f"Building {BENCH_IMAGE} from this checkout ...", flush=True)
        # The `build` stage goes first and alone: BuildKit would compile it together with the
        # `ui` stage, which runs an 8 GiB VM out of memory.
        for extra in (["--target", "build"], ["--no-cache-filter", "ui", "-t", BENCH_IMAGE]):
            run_logged(
                ["docker", "build", *extra, "-f", str(dockerfile), str(REPO)],
                build_log,
                timeout=3600,
            )
        print(f"Built {BENCH_IMAGE} in {time.monotonic() - started:.1f}s", flush=True)
    finally:
        shutil.rmtree(build_root, ignore_errors=True)


def combine_results(paths: list[str], out_dir: Path) -> int:
    parts = [json.loads(Path(path).read_text()) for path in paths]
    if not parts:
        raise BenchError("--combine needs at least one result file")
    base = json.loads(json.dumps(parts[0]))
    base["stacks"] = {}
    for part in parts:
        for stack, data in part.get("stacks", {}).items():
            base["stacks"][stack] = data
            if stack == "rust" and part.get("generator"):
                base["generator"] = part["generator"]
        base["generator"] = base.get("generator") or part.get("generator")
    base["started_at"] = min(p["started_at"] for p in parts)
    base["finished_at"] = max(p.get("finished_at", p["started_at"]) for p in parts)
    base["args"] = dict(base.get("args", {}))
    base["args"]["stack"] = "all"
    base["args"].pop("combine", None)
    missing = {"reference", "rust"} - set(base["stacks"])
    if missing:
        base["missing_stacks"] = sorted(missing)
    out_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    n = base["args"].get("dags", base.get("generator", {}).get("files", "x"))
    suffix = "" if not missing else "-partial"
    json_path = out_dir / f"{stamp}-n{n}{suffix}.json"
    md_path = out_dir / f"{stamp}-n{n}{suffix}.md"
    json_path.write_text(json.dumps(base, indent=2, sort_keys=False) + "\n")
    markdown = markdown_report(base)
    md_path.write_text(markdown + "\n")
    print(f"Results: {json_path}\n         {md_path}\n")
    print(markdown)
    return 0


def main() -> int:
    args = parse_args()
    if args.combine:
        return combine_results(args.combine, Path(args.out).resolve())
    if args.build_only:
        if image_exists():
            print(f"{BENCH_IMAGE} already exists; pass --rebuild via run.sh to replace it", flush=True)
        else:
            build_image()
        return 0
    if not image_exists():
        raise BenchError(
            f"{BENCH_IMAGE} is missing; build it first with: bash harness/bench/run.sh --build-only"
        )
    out_dir = Path(args.out).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    stamp = time.time_ns()
    work_root = BENCH_DIR / f".work-{stamp}"
    work_root.mkdir(parents=True, exist_ok=True)
    dags_template = work_root / "dags_template"
    result: dict = {
        "schema_version": 1,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "args": vars(args),
        "hardware": hardware_info(),
        "image": run_capture(
            ["docker", "image", "inspect", "--format", "{{.Id}}", BENCH_IMAGE],
            timeout=20,
            check=False,
        ).strip(),
        "config": {
            "load_examples": False,
            "dag_processor_refresh_interval": 2,
            "bundle_refresh_check_interval": 2,
            "min_file_process_interval": 30,
            "dag_file_processor_timeout": 1800,
            "min_serialized_dag_update_interval": 0,
            "steady_samples": STEADY_SAMPLES,
            "queue_sample_interval": QUEUE_SAMPLE_INTERVAL,
            "scheduler_dag_cache_size": os.environ.get("RUST_SCHEDULER_DAG_CACHE_SIZE") or "128",
        },
    }
    try:
        manifest = generate_dags(dags_template, args.dags, args.wide_tasks)
        import load

        manifest["dag_ids"] += load.generate(
            dags_template, args.active_dags, args.backlog, args.mapped
        )
        manifest["dags"] = len(manifest["dag_ids"])
        result["generator"] = {k: v for k, v in manifest.items() if k != "dag_ids"}
        result["generator"]["dag_ids_count"] = len(manifest["dag_ids"])
        print(
            f"Generated {manifest['dags']} DAGs from {manifest['files']} files",
            flush=True,
        )
        result["stacks"] = {}
        selected = ("reference", "rust") if args.stack == "all" else (args.stack,)
        for stack in selected:
            print(f"Running {stack} stack ...", flush=True)
            stack_started = time.monotonic()
            stack_result = run_stack(stack, args, work_root, dags_template, manifest)
            stack_result["wall_seconds"] = round(time.monotonic() - stack_started, 1)
            result["stacks"][stack] = stack_result
            edit_info = stack_result["change_latency"]["edit"]
            print(
                f"Finished {stack}: cold={stack_result['cold_parse']['seconds']}"
                f" edit_p50={edit_info.get('p50_seconds')}"
                f" edit_p95={edit_info.get('p95_seconds')}"
                f" wall={stack_result['wall_seconds']}s",
                flush=True,
            )

        result["finished_at"] = datetime.now(timezone.utc).isoformat()
        if args.stack == "all":
            json_path = out_dir / f"{timestamp}-n{args.dags}.json"
            md_path = out_dir / f"{timestamp}-n{args.dags}.md"
        else:
            json_path = out_dir / f"{timestamp}-n{args.dags}-{args.stack}.json"
            md_path = out_dir / f"{timestamp}-n{args.dags}-{args.stack}.md"
        json_path.write_text(json.dumps(result, indent=2, sort_keys=False) + "\n")
        markdown = markdown_report(result)
        md_path.write_text(markdown + "\n")
        print(f"\nResults: {json_path}\n         {md_path}\n")
        print(markdown)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        for stack in ("reference", "rust"):
            project = PROJECTS[stack]
            env_file = work_root / stack / "bench.env"
            if env_file.exists():
                cmd = compose_cmd(project, stack, env_file) + [
                    "logs",
                    "--no-color",
                    "--tail=30",
                ]
                try:
                    out = run_capture(cmd, timeout=30, check=False)
                    if out.strip():
                        print(f"--- {stack} compose logs ---\n{out[-3000:]}", file=sys.stderr)
                except Exception:
                    pass
        return 1
    finally:
        # Clean both bench-only compose projects, their volumes, then the work tree and image tag.
        for stack in ("reference", "rust"):
            project = PROJECTS[stack]
            env_file = work_root / stack / "bench.env"
            if env_file.exists():
                full_env = os.environ.copy()
                full_env["ENV_FILE_PATH"] = str(env_file)
                if args.keep_work:
                    for service in ("airflow-dag-processor", "airflow-scheduler"):
                        try:
                            logs = run_capture(
                                compose_cmd(project, stack, env_file)
                                + ["logs", "--no-color", service],
                                timeout=120,
                                check=False,
                            )
                            (work_root / stack / f"{service}.log").write_text(logs)
                        except Exception:
                            pass
                try:
                    subprocess.run(
                        compose_cmd(project, stack, env_file)
                        + ["down", "-v", "--remove-orphans"],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=180,
                        env=full_env,
                    )
                except Exception:
                    pass
        if args.clean_image:
            subprocess.run(
                ["docker", "image", "rm", "-f", BENCH_IMAGE],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        if args.keep_work:
            print(f"Kept work directory: {work_root}", flush=True)
        else:
            shutil.rmtree(work_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
