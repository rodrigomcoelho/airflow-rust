"""UI parity fixture: one task instance in every state plus a task group.

Parsed by the 3.4.0 dag-processor in the parity stack; the seed creates the task instances with
fixed timestamps so the grid, badges and filters exercise every state without a scheduler.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from airflow.utils.task_group import TaskGroup

with DAG(
    dag_id="ui_parity_states",
    dag_display_name="UI parity states",
    description="Fixture DAG: a running run with tasks in every display state.",
    doc_md="Fixture DAG used by the UI parity harness. Its seeded run is running.",
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    default_args={"owner": "ui-parity"},
    max_active_runs=1,
    tags=["ui-parity", "fixture"],
) as dag:
    success = EmptyOperator(task_id="state_success")
    failed = EmptyOperator(task_id="state_failed")
    upstream_failed = EmptyOperator(task_id="state_upstream_failed")
    running = EmptyOperator(task_id="state_running")
    queued = EmptyOperator(task_id="state_queued")
    scheduled = EmptyOperator(task_id="state_scheduled")
    skipped = EmptyOperator(task_id="state_skipped")
    up_for_retry = EmptyOperator(task_id="state_up_for_retry", retries=2)
    deferred = EmptyOperator(task_id="state_deferred")
    awaiting_input = EmptyOperator(task_id="state_awaiting_input")

    with TaskGroup(group_id="group_a") as group_a:
        group_first = EmptyOperator(task_id="group_first")
        group_second = EmptyOperator(task_id="group_second")
        group_first >> group_second

    success >> [failed, upstream_failed, running, queued, scheduled, skipped, up_for_retry]
    success >> [deferred, awaiting_input]
    success >> group_a
