from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("hardening_quick", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    BashOperator(task_id="quick", bash_command="echo quick")
