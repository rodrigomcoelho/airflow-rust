"""sc1_edited, second version: one more task, so the Dag gets a second dag_version."""

from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "sc1_edited", schedule=None, start_date=datetime(2026, 1, 1), catchup=False
) as dag:
    first = BashOperator(task_id="first", bash_command="true")
    second = BashOperator(task_id="second", bash_command="true")
    first >> second
