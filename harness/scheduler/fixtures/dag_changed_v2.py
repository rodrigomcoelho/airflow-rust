"""RSU Dag-changed corpus, second version: ``heavy`` is gone, ``extra`` is new."""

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
    extra = BashOperator(task_id="extra", bash_command="true")
    slow >> extra
