from datetime import datetime

from airflow.sdk import DAG, task

with DAG(
    dag_id="clear_edge_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    @task(
        retries=3,
        pool="edge_pool",
        pool_slots=2,
        queue="edge_queue",
        priority_weight=5,
    )
    def mapped_work(x):
        return x

    @task(priority_weight=2)
    def priority_sink():
        return None

    @task
    def default_retries_work():
        return None

    mapped_work.expand(x=[1, 2, 3]) >> priority_sink()
    default_retries_work()
