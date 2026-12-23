from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("worker_results", schedule=None, start_date=datetime(2026, 1, 1), catchup=False) as dag:
    BashOperator(task_id="ok", bash_command="echo ok")
    # The Airflow task fails, but the Celery wrapper that runs it returns normally.
    BashOperator(task_id="broken", bash_command="exit 3")
    # Try 1 fails, try 2 succeeds: one Celery row per attempt, both SUCCESS.
    BashOperator(
        task_id="retry",
        bash_command="test {{ ti.try_number }} -gt 1",
        retries=1,
        retry_delay=1,
    )

with DAG(
    "worker_results_no_api",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as no_api:
    # Consumed by a worker that cannot reach the Execution API: the workload never calls /run.
    BashOperator(task_id="no_api", bash_command="echo never", queue="results_no_api")
