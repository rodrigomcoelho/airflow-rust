"""Mutation hook probe: run creation by API, backfill and the scheduler, plus a raising hook."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task

with DAG(
    dag_id="mutation_hook_probe",
    schedule=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["harness"],
) as probe:
    EmptyOperator(task_id="empty")
    BashOperator(task_id="bash", bash_command="true")

    @task
    def decorated():
        return 1

    decorated()

with DAG(
    dag_id="mutation_hook_scheduled",
    schedule=timedelta(minutes=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["harness"],
) as scheduled:
    EmptyOperator(task_id="empty")
    BashOperator(task_id="bash", bash_command="true")

with DAG(
    dag_id="mutation_hook_boom",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["harness"],
) as boom:
    EmptyOperator(task_id="boom")
