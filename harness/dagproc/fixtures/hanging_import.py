"""D1 pool probe: hangs during import so the per-file timeout must kill only this child."""

import time

from airflow.sdk import DAG  # noqa: F401

while True:
    time.sleep(1)
