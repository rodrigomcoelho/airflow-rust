"""Dag with an executor_config encoding the native writer leaves to the reference fallback."""

from __future__ import annotations

from datetime import datetime, timedelta

from dateutil.relativedelta import relativedelta
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG


with DAG(
    dag_id="task_instance_settings_unsupported",
    schedule=timedelta(days=1),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["task-instance-settings"],
) as dag:
    EmptyOperator(
        task_id="unsupported",
        executor_config={"delta": relativedelta(months=1)},
    )
