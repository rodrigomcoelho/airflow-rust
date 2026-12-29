"""trigger-params probe: one required param and one bounded param, on a task with an outlet."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, Param

with DAG(
    dag_id="trigger_params_probe",
    schedule=None,
    params={
        "n": Param(type="integer"),
        "size": Param(3, type="integer", minimum=1),
    },
) as dag:
    EmptyOperator(task_id="t", outlets=[Asset("trigger_params_probe_asset")])
