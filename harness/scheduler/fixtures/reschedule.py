from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowRescheduleException


def wait(**context) -> None:
    if context.get("task_reschedule_count", 0) < 2:
        raise AirflowRescheduleException(reschedule_date=datetime.now(timezone.utc) + timedelta(seconds=1))


with DAG("reschedule", schedule=None, start_date=datetime(2026, 1, 1), tags=["harness"]) as dag:
    PythonOperator(task_id="wait", python_callable=wait)
