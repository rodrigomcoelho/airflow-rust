"""UI parity fixture: mapped log and HITL tasks with three expansion rows each.

Parsed by the 3.4.1 dag-processor in the parity stack; the seed creates the seven task instances
with fixed timestamps so the mapped task-instance headers, details and tab counts are deterministic.
"""

from __future__ import annotations

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.hitl import HITLOperator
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
    mapped_hitl = HITLOperator.partial(
        task_id="mapped_hitl",
        options=["Approve", "Reject"],
        body="The parity fixture waits for a human answer.",
    ).expand(
        subject=[
            "Approve the mapped fixture a?",
            "Approve the mapped fixture b?",
            "Approve the mapped fixture c?",
        ],
    )

    start >> [mapped, mapped_hitl]
