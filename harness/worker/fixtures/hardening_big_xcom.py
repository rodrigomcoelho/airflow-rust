from datetime import datetime

from airflow.sdk import DAG, task

XCOM_BYTES = 66 * 1024 * 1024


@task
def big():
    return "x" * XCOM_BYTES


@task
def check(value):
    assert len(value) == XCOM_BYTES, len(value)
    print(f"BIG_XCOM_OK {len(value)}")


with DAG("hardening_big_xcom", schedule=None, start_date=datetime(2026, 1, 1)) as dag:
    check(big())
