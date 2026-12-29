from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["learning"],
) as dag:

    hello_task = BashOperator(
        task_id="hello_task",
        bash_command="echo 'Hello! My first Airflow DAG is working!'",
    )

