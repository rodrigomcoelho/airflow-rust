from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup


with DAG(
    dag_id="diff_probe",
    schedule="0 1 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["alpha", "beta"],
    description="first",
    params={"region": "us-east", "limit": 10},
    default_args={"owner": "team-a", "retries": 1},
) as dag:
    first = BashOperator(
        task_id="first",
        bash_command="echo one",
        retries=2,
        doc_md="first task",
    )
    second = BashOperator(task_id="second", bash_command="echo two")
    mapped = BashOperator.partial(task_id="mapped").expand(
        bash_command=["echo mapped-a", "echo mapped-b"]
    )
    with TaskGroup("group_a", tooltip="group v1") as group_a:
        alpha = BashOperator(task_id="alpha", bash_command="echo alpha")
        beta = BashOperator(task_id="beta", bash_command="echo beta")
    third = BashOperator(task_id="third", bash_command="echo three")
    first >> [second, mapped, group_a] >> third
