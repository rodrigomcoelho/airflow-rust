from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.simple import PartitionedAtRuntime
from airflow.timetables.trigger import CronPartitionTimetable

with DAG(
    "partitioned",
    schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d"),
    start_date=datetime(2026, 1, 1),
    tags=["harness"],
) as dag:
    BashOperator(task_id="bash", bash_command="echo partitioned")

with DAG(
    "partitioned_at_runtime",
    schedule=PartitionedAtRuntime(),
    start_date=datetime(2026, 1, 1),
    tags=["harness"],
) as dag:
    BashOperator(task_id="bash", bash_command="echo at runtime")
