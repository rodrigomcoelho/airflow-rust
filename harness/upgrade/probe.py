"""Upgrade check (harness/upgrade/run.sh): a task reads what was written before the switch."""

from datetime import datetime

from airflow.sdk import DAG, BaseHook, Variable, task

with DAG("probe", schedule=None, start_date=datetime(2026, 1, 1)):

    @task
    def read():
        assert Variable.get("upgrade_secret") == "s3cret"
        conn = BaseHook.get_connection("upgrade_conn")
        assert (conn.password, conn.extra_dejson) == ("p4ss", {"k": 1})

    read()
