"""Probe that the previous Dag's module-level side effect did not touch the shared bridge."""

import os
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def probe() -> None:
    if "BRIDGE_LEAK" in os.environ:
        raise RuntimeError("bridge leaked a Dag module-level side effect across tasks")
    with open(os.environ["BRIDGE_TEST_FILE"], "a", encoding="utf-8") as handle:
        handle.write(f"probe {os.getppid()}\n")


def recycle() -> None:
    with open(os.environ["BRIDGE_TEST_FILE"], "a", encoding="utf-8") as handle:
        handle.write(f"recycle {os.getppid()}\n")


with DAG("bridge_probe", schedule=None, start_date=datetime(2026, 1, 1)) as probe_dag:
    PythonOperator(task_id="probe", python_callable=probe)

with DAG("bridge_recycle", schedule=None, start_date=datetime(2026, 1, 1)) as recycle_dag:
    PythonOperator(task_id="recycle", python_callable=recycle)
