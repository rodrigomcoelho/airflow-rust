"""UI parity fixture: one mapped task with three expansion rows.

Parsed by the 3.4.0 dag-processor in the parity stack; the seed creates the four task instances
with fixed timestamps so the mapped task-instance header, details and tab count are deterministic.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="ui_parity_mapped",
    dag_display_name="UI parity mapped",
    description="Fixture DAG: a mapped task with three instances.",
    doc_md="Fixture DAG used by the UI parity harness. Its mapped task expands to three rows.",
    start_date=datetime(2026, 1, 1),
    schedule="0 7 * * *",
    catchup=False,
    default_args={"owner": "ui-parity"},
    max_active_runs=1,
    tags=["ui-parity", "fixture"],
) as dag:
    start = EmptyOperator(task_id="start")
    mapped = BashOperator.partial(task_id="mapped_task").expand(
        bash_command=["echo a", "echo b", "echo c"],
    )

    start >> mapped
