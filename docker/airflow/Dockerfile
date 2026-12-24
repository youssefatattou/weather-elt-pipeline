# Pinned official image (Python 3.11). Install dbt in a separate virtual environment
# to avoid dependency conflicts with Airflow.
FROM apache/airflow:2.9.3-python3.11

USER airflow

COPY docker/airflow/requirements-dbt.txt /tmp/requirements-dbt.txt

RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
