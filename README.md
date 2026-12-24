# 🌦️ Weather ELT Pipeline

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.9.3-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.3-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green.svg)

This project collects hourly weather observations for Madrid, Barcelona, London, New York and Tokyo. Airflow runs the pipeline daily. Python loads the observations into PostgreSQL, dbt builds and tests analytical tables, and Metabase lets you explore the results.

## Architecture

```mermaid
flowchart TD
    A[Open-Meteo] --> B[Python extraction]
    B --> C[(PostgreSQL raw)]
    C --> D{Raw data checks}
    D -->|Pass| E[dbt staging and marts]
    E --> F[dbt tests]
    E --> G[Metabase]
```

The pipeline follows **ELT**. It loads hourly data before calculating daily metrics. You can change the analytical models without fetching the same observations again.

## Getting started

Install Docker with Compose, Git and Python 3. On Windows, use WSL2 with Docker Desktop integration. Allow about 4 GB of available RAM for the containers. Open-Meteo does not require an API key for non-commercial use.

```bash
git clone https://github.com/EstherMaria2002/weather-elt-pipeline.git
cd weather-elt-pipeline
bash scripts/init_env.sh
```

Skip the setup script if you already have a working `.env`. The script generates database passwords and Airflow keys. Set a unique `AIRFLOW_ADMIN_PASSWORD` before the first start. Never commit or share your environment file.

For manual setup, copy `.env.example` to `.env`, replace the example secrets and set `AIRFLOW_UID` to the output of `id -u` on Linux. To generate a Fernet key, run:

```bash
python3 -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

### Start the services

```bash
docker compose up -d --build
docker compose ps -a
```

The first build downloads images and installs dbt in a separate Python environment. The initialization container should exit with code 0. The remaining services stay up.

| Service | Default address | Access |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` and `AIRFLOW_ADMIN_PASSWORD` |
| Metabase | http://localhost:3000 | Create an administrator account in the setup wizard |
| PostgreSQL warehouse | localhost:5433 | `DWH_DB`, `DWH_USER` and `DWH_PASSWORD` |

Airflow metadata, the weather warehouse and Metabase settings use separate PostgreSQL instances.

## Follow a run

Open **weather_elt_pipeline** in Airflow. Check the latest run before triggering another one. The DAG skips historical catch-up runs. Select a task to inspect its logs.

1. **extract_load** requests hourly data for each city, filters out future hours and missing readings, then inserts rows into `raw.raw_weather_hourly`. The primary key combines city and observation time. Repeating the same load skips duplicates. The client retries temporary errors with exponential backoff and jitter. If a city still fails, successful cities are retained and Airflow can retry the task twice at five-minute intervals.
2. **validate_raw** checks that the table exists, contains rows and has recent ingestions. This allows a manual rerun to pass even if all incoming observations already exist.
3. **dbt_run** installs dependencies with `dbt deps` and builds the models with `dbt run`.
4. **dbt_test** runs data quality checks including uniqueness, required values, accepted cities and sources, relationships, ranges and freshness.

### Inspect the warehouse

```bash
docker compose exec postgres_dwh sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

In psql, run:

```sql
SELECT city, source, COUNT(*) AS observations, MAX(observed_at) AS latest
FROM raw.raw_weather_hourly
GROUP BY city, source;

SELECT observed_date, city_name, temp_avg_c, precipitation_total_mm, observations_count
FROM marts.agg_weather_daily
ORDER BY observed_date DESC, city_name
LIMIT 10;
```

The current day may be incomplete. Check the observation count before comparing daily totals. Type `\q` to leave psql.

## Connect Metabase

1. Open Metabase and create an administrator account. You can skip adding data during initial setup.
2. Under **Admin → Databases → Add database**, choose PostgreSQL. Name the connection **Weather DWH**.
3. Use host `postgres_dwh`, port `5432`, database `weather_dwh` (or your `DWH_DB`), and the read-only credentials `BI_READONLY_USER` and `BI_READONLY_PASSWORD`. The host address and port differ from those used outside Docker.
4. Create a question from **Weather DWH → marts → Agg Weather Daily**. Plot average temperature by observed date and city as a line chart.
5. Save the question and add it to a new dashboard. See [example queries](metabase/example_questions.sql) for hourly trends and cumulative precipitation.

## Project guide

| Path | Purpose |
|---|---|
| [dags/weather_elt_dag.py](dags/weather_elt_dag.py) | Schedule and task dependencies |
| [scripts/extract_load.py](scripts/extract_load.py) | API requests, parsing and inserts |
| [scripts/validate_raw.py](scripts/validate_raw.py) | Post-load validation |
| [scripts/dwh.py](scripts/dwh.py) | Database connections |
| [scripts/init_env.sh](scripts/init_env.sh) | Environment setup |
| [dbt/models/staging](dbt/models/staging) | Clean hourly observations and keep one row per city and hour |
| [dbt/models/marts](dbt/models/marts) | City dimension, hourly fact table and daily aggregates |
| [dbt/macros](dbt/macros) | Custom schema names |
| [docker](docker) | Airflow image and warehouse initialization scripts |
| [docker-compose.yml](docker-compose.yml) | Containers, volumes, ports and dependencies |
| [tests](tests) | Python tests and DAG integrity checks |
| [Makefile](Makefile) | Common development commands |
| [.github/workflows/ci.yml](.github/workflows/ci.yml) | Automated checks |

## Configuration

| Variable | Purpose |
|---|---|
| WEATHER_PAST_DAYS | Days of past observations requested per run, default 2 |
| VALIDATION_MAX_AGE_HOURS | Maximum age of the most recent ingestion, default 30 hours |
| USE_MOCK_ON_FAILURE | If true, generate synthetic readings when a request fails. Development only. Check the source column for mock rows. |
| AIRFLOW_WEBSERVER_PORT, METABASE_PORT, DWH_HOST_PORT | Ports exposed on the host |
| DWH_* | Warehouse connection settings |
| BI_READONLY_* | Read-only warehouse credentials for Metabase |

## Testing

Run the Python tests in a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
```

The DAG integrity test requires Airflow. To include it, run this inside the scheduler container:

```bash
docker compose exec airflow_scheduler bash -c "pip install --user -q pytest && python -m pytest -q /opt/airflow/tests"
```

## Troubleshooting

- **Port already allocated** — Change the corresponding host port in `.env` and run `docker compose up -d`.
- **Permission denied** — Check that `AIRFLOW_UID` matches `id -u` on Linux and the mounted logs, dags and dbt folders are writable.
- **Missing dbt profile** — Check the mounted project and profile with the command below.
- **Metabase connection refused** — Use the internal hostname and port listed above. Wait for the warehouse health check.
- **Missing read-only role** — Initialization scripts run only when PostgreSQL creates its data volume. Editing credentials in the environment does not update existing roles.
- **API failure** — Check Airflow task logs for retries. Enable the mock fallback only for development, then recreate the affected containers.
- **dbt dependency failure** — Verify outbound access to hub.getdbt.com from the container.
- **Slow startup** — Give Metabase a few minutes and inspect its logs.

```bash
docker compose exec airflow_scheduler bash -c 'ls "$DBT_PROFILES_DIR" && /home/airflow/dbt_venv/bin/dbt debug --project-dir "$DBT_PROFILES_DIR"'
docker compose logs --tail=80 metabase
docker compose logs -f airflow_scheduler
```

## Stop the stack

Use `docker compose down` to stop the services and retain named volumes. Adding `-v` deletes those volumes, including the warehouse and application data.

## License

Distributed under the [MIT license](LICENSE).
