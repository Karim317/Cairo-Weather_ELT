
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


with DAG(
    dag_id="cairo_weather_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["weather", "elt", "dbt"],
) as dag:

    extract_load = BashOperator(
        task_id="extract_load_weather",
        bash_command="python /opt/airflow/src/extract_load.py",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="dbt run --project-dir /opt/airflow/dbt_project",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="dbt test --project-dir /opt/airflow/dbt_project",
    )

    extract_load >> dbt_run >> dbt_test
