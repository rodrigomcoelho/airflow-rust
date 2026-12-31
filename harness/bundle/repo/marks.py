import os
import time

DIR = "/opt/airflow/logs/bt"


def mark(context, what, value):
    os.makedirs(DIR, exist_ok=True)
    with open(f"{DIR}/marks", "a") as marks:
        marks.write(f"{context['dag'].dag_id} {context['run_id']} {what} {value}\n")


def gate():
    while not os.path.exists(f"{DIR}/gate"):
        time.sleep(1)
