"""End-to-end canary for the Rust stack.

One Bash task, one XCom producer, one consumer, one task that fails its first attempt and
succeeds on the retry, and one task that defers to the triggerer. Manual schedule only, so a
run is created on demand and the harness never races a timetable.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensorAsync
from airflow.sdk import DAG


def produce() -> int:
    return 42


def consume(ti) -> None:
    value = ti.xcom_pull(task_ids="produce")
    if value != 42:
        raise ValueError(f"canary: unexpected xcom value {value!r}")


def flaky(ti) -> None:
    if ti.try_number == 1:
        raise ValueError("canary: first attempt always fails")


with DAG(
    dag_id="canary",
    description="End-to-end canary for the Rust stack",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["canary"],
) as dag:
    bash = BashOperator(task_id="bash", bash_command="echo canary")

    produce_task = PythonOperator(task_id="produce", python_callable=produce)

    consume_task = PythonOperator(task_id="consume", python_callable=consume)

    retry_task = PythonOperator(
        task_id="flaky",
        python_callable=flaky,
        retries=2,
        retry_delay=timedelta(seconds=1),
    )

    deferrable = TimeDeltaSensorAsync(task_id="deferrable", delta=timedelta(seconds=5))

    bash >> produce_task >> consume_task >> retry_task >> deferrable
