"""Dag with a module-level side effect that must stay in the task-runner child, not the bridge."""

import os
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

# Imported only by the task runner that parses this file; if the long-lived bridge imported user
# Dag code, this variable would leak into the next task on the same slot.
os.environ["BRIDGE_LEAK"] = "leaked"


def record() -> None:
    with open(os.environ["BRIDGE_TEST_FILE"], "a", encoding="utf-8") as handle:
        handle.write(f"leak {os.getppid()}\n")


with DAG("bridge_leak", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    PythonOperator(task_id="record", python_callable=record)
