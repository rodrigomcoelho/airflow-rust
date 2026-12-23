from datetime import datetime

from airflow.partition_mappers import StartOfDayMapper
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, PartitionedAssetTimetable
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

curated = Asset(name="small_diff_partitioned", uri="s3://small-diff/curated")

with DAG(
    "partitioned_asset",
    schedule=PartitionedAssetTimetable(
        assets=curated,
        partition_mapper_config={curated: StartOfDayMapper()},
    ),
    start_date=datetime(2026, 1, 1),
    tags=["harness"],
) as dag:
    EmptyOperator(task_id="load", outlets=[curated])
