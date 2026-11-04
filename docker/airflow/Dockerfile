# Imagen oficial fijada (Python 3.11). dbt se instala en un virtualenv aislado
# para evitar conflictos de dependencias con Airflow.
FROM apache/airflow:2.9.3-python3.11

USER airflow

COPY docker/airflow/requirements-dbt.txt /tmp/requirements-dbt.txt

RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt
