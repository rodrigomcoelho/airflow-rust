from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("config_options", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="probe", bash_command="echo probe")
