from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("hardening_kill", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    for index in range(4):
        BashOperator(task_id=f"hold_{index}", bash_command="sleep 8; echo held")

with DAG("hardening_next", schedule=None, start_date=datetime(2026, 1, 1)) as next_dag:
    BashOperator(task_id="next", bash_command="echo next")
