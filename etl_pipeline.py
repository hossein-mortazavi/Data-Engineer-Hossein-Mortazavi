from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

from src.tasks import (
    extract_data,
    transform_data,
    validate_data,
    load_to_warehouse,
    generate_reports,
)

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="end_to_end_data_pipeline",
    description="Extract, transform, validate, load, model, and report order data.",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["portfolio", "pyspark", "dbt", "postgres"],
) as dag:
    extract = PythonOperator(
        task_id="extract_source_data",
        python_callable=extract_data,
    )

    transform = PythonOperator(
        task_id="transform_with_spark",
        python_callable=transform_data,
    )

    validate = PythonOperator(
        task_id="validate_data_quality",
        python_callable=validate_data,
    )

    load = PythonOperator(
        task_id="load_postgres_warehouse",
        python_callable=load_to_warehouse,
    )

    dbt_run = BashOperator(
        task_id="build_dbt_models",
        bash_command="cd /opt/airflow/project/dbt && dbt run --profiles-dir .",
    )

    reports = PythonOperator(
        task_id="generate_pipeline_reports",
        python_callable=generate_reports,
    )

    extract >> transform >> validate >> load >> dbt_run >> reports
