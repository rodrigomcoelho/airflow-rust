"""A Dag file that takes its parse process down."""

import os

from airflow.sdk import DAG

os._exit(3)
