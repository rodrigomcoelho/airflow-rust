"""Bridge for the native worker: one workload on stdin, run it exactly like the Celery task does.

Mirrors `celery_executor_utils.py:239-275` (validate the `ExecutorWorkload`, call
`BaseExecutor.run_workload`) without Celery.
"""

import sys

from pydantic import TypeAdapter

from airflow.executors.base_executor import BaseExecutor
from airflow.executors.workloads import ExecutorWorkload


def main() -> int:
    workload = TypeAdapter(ExecutorWorkload).validate_json(sys.stdin.read())
    return BaseExecutor.run_workload(workload)


if __name__ == "__main__":
    sys.exit(main())
