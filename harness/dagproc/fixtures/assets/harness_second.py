from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, dag

deleted = Asset(name="harness_deleted", uri="s3://harness/deleted")


@dag(dag_id="harness_second", schedule=[deleted])
def harness_second():
    pass


harness_second()


# Task ports accept anything; only the ones that deserialize to an asset or an alias count.
@dag(dag_id="harness_ports")
def harness_ports():
    EmptyOperator(
        task_id="ports",
        inlets=["plain_text", 5, {"k": "v"}, ("a", "b")],
        outlets=[Asset(name="harness_port_a") | Asset(name="harness_port_b")],
    )


harness_ports()


# No asset anywhere: `asset_expression` must stay SQL NULL.
@dag(dag_id="harness_no_assets")
def harness_no_assets():
    EmptyOperator(task_id="nothing")


harness_no_assets()
