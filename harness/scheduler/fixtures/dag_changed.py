"""RSU Dag-changed corpus: a running run whose Dag is edited under it.

The A/B harness edits this file while the slow task runs: first it deletes ``heavy``
and adds ``extra``, then it brings ``heavy`` back. Each edit is reparsed explicitly.
"""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "dag_changed",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag_changed:
    slow = BashOperator(task_id="slow", bash_command="sleep 300")
    heavy = BashOperator(task_id="heavy", bash_command="true")
    slow >> heavy
