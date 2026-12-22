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
third = Asset(name="harness_third", uri="s3://harness/third")
alias = AssetAlias("harness_alias")


@dag(dag_id="harness_assets", schedule=[shared, third, alias])
def harness_assets():
    EmptyOperator(task_id="produce", outlets=[shared])
    EmptyOperator(task_id="produce_alias", outlets=[alias])


harness_assets()


same_name = Asset(name="harness_shared", uri="s3://harness/other")
same_uri = Asset(name="harness_other", uri="s3://harness/shared")


@dag(dag_id="harness_conflicts", schedule=[same_name, same_uri])
def harness_conflicts():
    pass


harness_conflicts()
