from datetime import datetime

from airflow.example_dags.plugins.workday import AfterWorkdayTimetable
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetAndTimeSchedule, AssetOrTimeSchedule, DAG

with DAG(
    dag_id="backfill_asset_custom_probe",
    schedule=AssetOrTimeSchedule(
        timetable=AfterWorkdayTimetable(),
        assets=[Asset("s3://backfill-asset-custom")],
    ),
    start_date=datetime(2026, 11, 1),
    catchup=False,
):
    EmptyOperator(task_id="noop")

with DAG(
    dag_id="backfill_asset_and_custom_probe",
    schedule=AssetAndTimeSchedule(
        timetable=AfterWorkdayTimetable(),
        assets=[Asset("s3://backfill-asset-and-custom")],
    ),
    start_date=datetime(2026, 11, 1),
    catchup=False,
):
    EmptyOperator(task_id="noop")
