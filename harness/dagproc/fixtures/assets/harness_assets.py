from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, AssetAccessControl, AssetAlias, dag

shared = Asset(
    name="harness_shared",
    uri="s3://harness/shared",
    group="harness",
    extra={"k": "v"},
    access_control=AssetAccessControl(
        producer_teams=["team_producer"], consumer_teams=["team_consumer"], allow_global=False
    ),
)
second = Asset(name="harness_second", uri="s3://harness/second")
alias = AssetAlias("harness_alias")


@dag(
    dag_id="harness_assets",
    schedule=[
        shared,
        second,
        alias,
        Asset.ref(name="harness_by_name"),
        Asset.ref(uri="s3://harness/by-uri"),
    ],
)
def harness_assets():
    EmptyOperator(task_id="produce", outlets=[shared, second], inlets=[second])
    EmptyOperator(task_id="produce_alias", outlets=[alias])


harness_assets()

