"""UI parity fixture: a DAG whose last run failed and left an upstream_failed task.

Parsed by the 3.4.0 dag-processor in the parity stack; the seed around it is fixed so every state
badge and the task-instance dependency view have a deterministic input.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="ui_parity_failed",
    dag_display_name="UI parity failed",
    description="Fixture DAG: a failed run with retries and an upstream failure.",
    doc_md="Fixture DAG used by the UI parity harness. The seeded run failed.",
    start_date=datetime(2026, 1, 1),
    schedule="0 5 * * *",
    catchup=False,
    default_args={"owner": "ui-parity"},
    max_active_runs=1,
    tags=["ui-parity", "fixture"],
) as dag:
    prepare = EmptyOperator(task_id="prepare")
    failing_task = EmptyOperator(task_id="failing_task", retries=2)
    after_failure = EmptyOperator(task_id="after_failure")
    cleanup = EmptyOperator(task_id="cleanup", trigger_rule="all_done")

    prepare >> failing_task >> after_failure
    prepare >> cleanup
