import os
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def check_worker_mem() -> None:
    worker_pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/comm", encoding="utf-8") as handle:
                comm = handle.read().strip()
        except OSError:
            continue
        if comm == "airflow-worker":
            worker_pids.append(entry)
    assert worker_pids, "airflow-worker process not found in /proc"
    for pid in worker_pids:
        try:
            with open(f"/proc/{pid}/mem", "rb") as handle:
                handle.read(1)
        except PermissionError:
            continue
        raise AssertionError(f"/proc/{pid}/mem is readable from the task")
    print(f"WORKER_MEM_DENIED {len(worker_pids)}")


with DAG("hardening_proc_mem", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    PythonOperator(task_id="check_mem", python_callable=check_worker_mem)
