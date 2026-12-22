"""Scheduler readiness and retry-deadline probe for effective task settings."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, TriggerRule


def noop(x=None):
    return x


with DAG(
    dag_id="task_instance_settings_scheduler",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["task-instance-settings"],
) as dag:
    all_done_upstream = EmptyOperator(task_id="all_done_upstream")
    mapped_all_done = PythonOperator.partial(
        task_id="mapped_all_done",
        python_callable=noop,
        trigger_rule=TriggerRule.ALL_DONE,
    ).expand(op_args=[[1]])
    all_done_upstream >> mapped_all_done

    depends_upstream = EmptyOperator(task_id="depends_upstream")
    mapped_depends = PythonOperator.partial(
        task_id="mapped_depends",
        python_callable=noop,
        depends_on_past=True,
    ).expand(op_args=[[1]])
    depends_upstream >> mapped_depends

    ready_canary = PythonOperator(task_id="ready_canary", python_callable=noop)

    retry_outer = EmptyOperator(
        task_id="retry_outer",
        retry_delay=timedelta(seconds=7),
        retry_exponential_backoff=1.5,
        max_retry_delay=timedelta(seconds=60),
    )
    mapped_retry = PythonOperator.partial(
        task_id="mapped_retry",
        python_callable=noop,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=2.0,
        max_retry_delay=timedelta(seconds=120),
    ).expand(op_args=[[1]])
    retry_default = EmptyOperator(task_id="retry_default")
