"""SC4 corpus: asset-triggered, asset-gated and asset-conflicting Dags.

Every Dag schedules assets and runs one Bash task, so a created run stays active while
no worker consumes its tasks.
"""

from __future__ import annotations

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, AssetAlias, AssetOrTimeSchedule, CronTriggerTimetable
from airflow.timetables.assets import AssetAndTimeSchedule

START = pendulum.datetime(2026, 1, 1, tz="UTC")


def make(dag_id: str, schedule, **kwargs) -> DAG:
    with DAG(dag_id=dag_id, schedule=schedule, start_date=START, catchup=False, **kwargs) as dag:
        BashOperator(task_id="only", bash_command="true")
    return dag


one = Asset("s3://sc4/one")
a = Asset("s3://sc4/a")
b = Asset("s3://sc4/b")
c = Asset("s3://sc4/c")
alias = AssetAlias("sc4-alias")
alias_asset = Asset("s3://sc4/alias-asset")
gated = Asset("s3://sc4/gated")
or_time = Asset("s3://sc4/or-time")
limit = Asset("s3://sc4/limit")
paused = Asset("s3://sc4/paused")
stale = Asset("s3://sc4/stale")
stale_other = Asset("s3://sc4/stale-other")
conflict_1 = Asset(name="s3://sc4/conflict", uri="s3://sc4/conflict/1")
conflict_2 = Asset(name="s3://sc4/conflict", uri="s3://sc4/conflict/2")

sc4_one = make("sc4_one", [one])
sc4_and = make("sc4_and", [a & b])
sc4_or = make("sc4_or", [a | c])
sc4_alias = make("sc4_alias", [alias, alias_asset])
sc4_gated = make(
    "sc4_gated",
    AssetAndTimeSchedule(
        timetable=CronTriggerTimetable("@daily", timezone="UTC"), assets=gated
    ),
)
sc4_or_time = make(
    "sc4_or_time",
    AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("@daily", timezone="UTC"), assets=or_time
    ),
)
sc4_limit = make("sc4_limit", [limit], max_active_runs=1)
sc4_paused = make("sc4_paused", [paused])
sc4_stale = make("sc4_stale", [stale, stale_other])
sc4_conflict_a = make("sc4_conflict_a", [conflict_1])
sc4_conflict_b = make("sc4_conflict_b", [conflict_2])
