from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import BaseOperator, BaseOperatorLink, DAG


class ProbeLink(BaseOperatorLink):
    """Serialized as its name + `xcom_key`; the deserialized XComOperatorLink reads the XCom."""

    name = "Probe"

    def get_link(self, operator, *, ti_key=None, **kwargs):
        return "unused-after-serialization"


class NullLink(BaseOperatorLink):
    name = "Null"

    def get_link(self, operator, *, ti_key=None, **kwargs):
        return None


class LinkOperator(BaseOperator):
    operator_extra_links = (ProbeLink(), NullLink())

    def execute(self, context):
        context["ti"].xcom_push(
            key="_link_ProbeLink", value="https://example.com/probe"
        )


with DAG(
    dag_id="extra_links_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
) as dag:
    linked = LinkOperator(task_id="linked")
    plain = BashOperator(task_id="plain", bash_command="echo plain")
