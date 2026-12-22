from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("worker_queues", schedule=None, start_date=datetime(2026, 1, 1), catchup=False) as dag:
    BashOperator(task_id="on_a", bash_command="echo queue_a", queue="sc1_queue_a")
    BashOperator(task_id="on_b", bash_command="echo queue_b", queue="sc1_queue_b")

with DAG("worker_queue_config", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="on_config", bash_command="echo queue_cfg", queue="sc1_queue_cfg")
