"""DAG diario: extract_load -> validate_raw -> dbt_run -> dbt_test."""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = os.environ.get("DBT_BIN", "/home/airflow/dbt_venv/bin/dbt")
DBT_FLAGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"


def _extract_load() -> dict:
    # Imports dentro de la función: el parseo del DAG no depende de psycopg2/requests.
    from extract_load import run_extract_load
    return run_extract_load()


def _validate_raw() -> dict:
    from validate_raw import run_validation
    return run_validation()


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_elt_pipeline",
    description="ELT diario: Open-Meteo -> PostgreSQL (raw) -> dbt (staging/marts)",
    default_args=default_args,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["elt", "weather", "dbt"],
    doc_md=__doc__,
) as dag:

    extract_load = PythonOperator(task_id="extract_load", python_callable=_extract_load)

    validate_raw = PythonOperator(task_id="validate_raw", python_callable=_validate_raw)

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{DBT_BIN} deps {DBT_FLAGS} && {DBT_BIN} run {DBT_FLAGS}",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{DBT_BIN} test {DBT_FLAGS}",
    )

    extract_load >> validate_raw >> dbt_run >> dbt_test
