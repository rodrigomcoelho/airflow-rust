from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("hardening_load", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    for index in range(8):
        BashOperator(task_id=f"load_{index}", bash_command=f"sleep {index + 1}; echo load")
