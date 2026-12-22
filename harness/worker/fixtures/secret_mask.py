"""Task logs must mask connection/variable/MaskSecret values, exceptions and multiline output."""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG
from airflow.sdk.bases.hook import BaseHook
from airflow.sdk.definitions.variable import Variable
from airflow.sdk.log import mask_secret
from airflow.providers.standard.operators.python import PythonOperator


def leak() -> None:
    variable = Variable.get("secret_password")
    connection = BaseHook.get_connection("secret_conn")
    multiline = "masked-multiline-secret-line1\nmasked-multiline-secret-line2"
    mask_secret(multiline)
    print("variable:", variable)
    print("password:", connection.password)
    print("extra:", connection.extra)
    print("multiline:", multiline)
    raise RuntimeError(
        f"failed with {variable} {connection.password} {connection.extra} "
        "masked-multiline-secret-line1 masked-multiline-secret-line2"
    )


with DAG("secret_mask", schedule=None, start_date=datetime(2026, 1, 1), tags=["harness"]) as dag:
    PythonOperator(task_id="leak", python_callable=leak)
