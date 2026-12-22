"""Mapped task with retries=2 that fails its first two attempts and succeeds on the third."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def flaky(ti):
    if ti.try_number <= 2:
        raise RuntimeError(f"mapped retry probe fails try {ti.try_number}")
    return "ok"


with DAG(
    dag_id="task_instance_settings_retry",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["task-instance-settings"],
) as dag:
    PythonOperator.partial(
        task_id="mapped_retry",
        python_callable=flaky,
        retries=2,
        retry_delay=timedelta(seconds=1),
        pool="mapped_pool",
        pool_slots=1,
        queue="mapped_queue",
    ).expand(op_args=[[]])
