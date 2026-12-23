from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    "worker_executor_events",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:
    BashOperator(task_id="work", bash_command="echo work")
    # Nobody consumes this queue: the attempts stay queued with a Celery task id.
    BashOperator(task_id="queued_only", bash_command="echo never", queue="events_unconsumed")
    BashOperator(
        task_id="retryable",
        bash_command="echo never",
        queue="events_unconsumed",
        retries=1,
        retry_delay=1,
    )
    BashOperator(task_id="resumed", bash_command="echo never", queue="events_unconsumed")

with DAG(
    "worker_executor_events_down",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as down:
    BashOperator(task_id="queued", bash_command="echo never", queue="events_unconsumed")
