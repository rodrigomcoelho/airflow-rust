from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("local_executor_ok", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="ok", bash_command="echo ok")

with DAG("local_executor_sigkill", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="sigkill_self", bash_command="sleep 1; kill -9 $$")

with DAG("local_executor_import_error", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="import_error", bash_command='python -c "import no_such_module_local_executor_probe"')

with DAG("local_executor_long", schedule=None, start_date=datetime(2026, 1, 1), catchup=False):
    BashOperator(task_id="long_running", bash_command="sleep 120")
