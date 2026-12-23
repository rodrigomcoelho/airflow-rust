"""A mapped task for the XCom A/B harness: the port resolves a task's own top-level region."""

from airflow import DAG
from airflow.decorators import task

with DAG("mapped_probe", schedule=None) as dag:

    @task
    def mapped(x):
        return x

    mapped.expand(x=[1, None, 3])
