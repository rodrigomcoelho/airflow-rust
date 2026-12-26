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
    BashOperator(
        task_id="configured",
        bash_command="true",
        executor_config={"note": "x"},
    )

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

with DAG(
    dag_id="mutation_hook_identity",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["harness"],
) as identity:
    EmptyOperator(task_id="identity")

with DAG(
    dag_id="mutation_hook_retry",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["harness"],
) as retry:
    # Fails its first try; the retry is refreshed from the task at scheduling, where the hook
    # runs again (Mode Refresh).
    # The delay leaves time to stop the worker before either retry is due.
    # `parked`: the hook changes the state of its retry, which wins over the scheduling write.
    for task_id in ("flaky", "parked"):
        BashOperator(
            task_id=task_id,
            bash_command="exit 1",
            retries=1,
            retry_delay=timedelta(seconds=20),
        )

# Six distinct Dag versions in one child exercise its four-document cache.
for number in range(1, 6):
    with DAG(
        dag_id=f"mutation_hook_extra_{number}",
        schedule=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["harness"],
    ):
        EmptyOperator(task_id="empty")
