from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, TaskGroup


with DAG(
    dag_id="diff_probe",
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["beta", "gamma"],
    description="second",
    params={"limit": 20, "region": "us-east"},
    default_args={"owner": "team-b", "retries": 2},
) as dag:
    first = BashOperator(
        task_id="first",
        bash_command="echo one v2",
        retries=5,
        doc_md="first task v2",
    )
    mapped = BashOperator.partial(task_id="mapped", retries=3).expand(
        bash_command=["echo mapped-a", "echo mapped-c"]
    )
    with TaskGroup("group_a", tooltip="group v2") as group_a:
        alpha = BashOperator(task_id="alpha", bash_command="echo alpha")
        gamma = BashOperator(task_id="gamma", bash_command="echo gamma")
    third = BashOperator(
        task_id="third",
        bash_command="echo three",
        execution_timeout=timedelta(seconds=30),
    )
    fourth = BashOperator(task_id="fourth", bash_command="echo four")
    first >> mapped >> group_a >> third >> fourth
