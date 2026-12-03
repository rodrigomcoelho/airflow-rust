from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("concurrency", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    for index in range(4):
        BashOperator(task_id=f"nap_{index}", bash_command="sleep 2")
