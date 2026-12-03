from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("canary", schedule=None, start_date=datetime(2026, 1, 1), tags=["duplicate"]):
    BashOperator(task_id="noop", bash_command="true")
