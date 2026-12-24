"""Extract data from Open-Meteo and load it idempotently into the PostgreSQL raw layer.

- Retry transient errors using exponential backoff and jitter.
- Send standard logs to the Airflow UI.
- Prevent duplicate inserts with PRIMARY KEY (city, observed_at) and ON CONFLICT DO NOTHING.
- Optionally use synthetic data in development (USE_MOCK_ON_FAILURE=true).
"""
from __future__ import annotations

import logging
import math
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from psycopg2.extras import execute_values

from dwh import get_connection

logger = logging.getLogger(__name__)

API_URL = "https://api.open-meteo.com/v1/forecast"
HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

# If you change this list, update the dbt accepted_values test for city_name.
CITIES: list[dict[str, Any]] = [
    {"name": "Madrid", "latitude": 40.4168, "longitude": -3.7038},
    {"name": "Barcelona", "latitude": 41.3874, "longitude": 2.1686},
    {"name": "London", "latitude": 51.5072, "longitude": -0.1276},
    {"name": "New York", "latitude": 40.7128, "longitude": -74.0060},
    {"name": "Tokyo", "latitude": 35.6762, "longitude": 139.6503},
]

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.raw_weather_hourly (
    city                  TEXT             NOT NULL,
    latitude              DOUBLE PRECISION NOT NULL,
    longitude             DOUBLE PRECISION NOT NULL,
    observed_at           TIMESTAMPTZ      NOT NULL,
    temperature_2m        DOUBLE PRECISION,
    relative_humidity_2m  DOUBLE PRECISION,
    precipitation         DOUBLE PRECISION,
    wind_speed_10m        DOUBLE PRECISION,
    source                TEXT             NOT NULL DEFAULT 'open-meteo',
    ingested_at           TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (city, observed_at)
);
"""

INSERT_SQL = """
INSERT INTO raw.raw_weather_hourly
    (city, latitude, longitude, observed_at, temperature_2m,
     relative_humidity_2m, precipitation, wind_speed_10m, source)
VALUES %s
ON CONFLICT (city, observed_at) DO NOTHING
RETURNING 1
"""


class ExtractionError(Exception):
    """Could not retrieve or parse API data."""


class RetryableError(Exception):
    """Temporary error that warrants a retry."""


# --- Extraction ---
def fetch_city_weather(
    city: dict[str, Any],
    past_days: int,
    session: requests.Session | None = None,
    max_retries: int = 4,
    base_delay: float = 2.0,
    timeout: int = 30,
) -> dict[str, Any]:
    """Fetch JSON for one city with retries and exponential backoff."""
    session = session or requests.Session()
    params = {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "hourly": ",".join(HOURLY_VARS),
        "past_days": past_days,
        "forecast_days": 1,
        "timezone": "UTC",
    }
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(API_URL, params=params, timeout=timeout)
            if resp.status_code in RETRYABLE_STATUS:
                raise RetryableError(f"HTTP {resp.status_code}")
            resp.raise_for_status()
            return resp.json()
        except (requests.Timeout, requests.ConnectionError, RetryableError) as exc:
            if attempt == max_retries:
                raise ExtractionError(
                    f"{city['name']}: all {max_retries} attempts failed ({exc})"
                ) from exc
            delay = base_delay * 2 ** (attempt - 1) + random.uniform(0, 1)
            logger.warning(
                "%s: attempt %d/%d failed (%s). Retrying in %.1fs",
                city["name"], attempt, max_retries, exc, delay,
            )
            time.sleep(delay)
        except requests.RequestException as exc:  # 4xx and other non-retryable errors
            raise ExtractionError(f"{city['name']}: non-retryable error ({exc})") from exc
    raise ExtractionError(f"{city['name']}: no response")  # pragma: no cover


def parse_response(
    city: dict[str, Any], payload: dict[str, Any], now: datetime | None = None
) -> list[tuple]:
    """Convert column-oriented Open-Meteo JSON to rows, skipping future hours and nulls."""
    now = now or datetime.now(timezone.utc)
    try:
        hourly = payload["hourly"]
        times = hourly["time"]
        series = {v: hourly[v] for v in HOURLY_VARS}
    except (KeyError, TypeError) as exc:
        raise ExtractionError(f"{city['name']}: unexpected API response ({exc})") from exc

    rows: list[tuple] = []
    for i, t in enumerate(times):
        ts = datetime.fromisoformat(t).replace(tzinfo=timezone.utc)
        if ts > now or series["temperature_2m"][i] is None:
            continue
        rows.append((
            city["name"], city["latitude"], city["longitude"], ts,
            series["temperature_2m"][i], series["relative_humidity_2m"][i],
            series["precipitation"][i], series["wind_speed_10m"][i], "open-meteo",
        ))
    return rows


def generate_mock_rows(
    city: dict[str, Any], past_days: int, now: datetime | None = None
) -> list[tuple]:
    """Generate deterministic synthetic data per city and hour for development only."""
    now = (now or datetime.now(timezone.utc)).replace(minute=0, second=0, microsecond=0)
    rows = []
    for h in range(past_days * 24):
        ts = now - timedelta(hours=h)
        rng = random.Random(f"{city['name']}-{ts.isoformat()}")
        temp = 15 + 8 * math.sin(2 * math.pi * (ts.hour - 9) / 24) + rng.uniform(-1.5, 1.5)
        rows.append((
            city["name"], city["latitude"], city["longitude"], ts,
            round(temp, 1), round(rng.uniform(35, 90), 1),
            round(max(0.0, rng.uniform(-0.5, 1.0)), 2), round(rng.uniform(2, 25), 1), "mock",
        ))
    return rows


# --- Loading ---
def ensure_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)


def load_rows(conn, rows: list[tuple]) -> int:
    """Insert rows, ignoring duplicates. Return the number of new rows."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        inserted = execute_values(cur, INSERT_SQL, rows, page_size=500, fetch=True)
    return len(inserted)


# --- Orchestration ---
def run_extract_load(
    past_days: int | None = None, use_mock_on_failure: bool | None = None
) -> dict[str, Any]:
    past_days = past_days or int(os.environ.get("WEATHER_PAST_DAYS", "2"))
    if use_mock_on_failure is None:
        use_mock_on_failure = os.environ.get("USE_MOCK_ON_FAILURE", "false").lower() == "true"

    all_rows: list[tuple] = []
    failures: dict[str, str] = {}
    with requests.Session() as session:
        for city in CITIES:
            try:
                payload = fetch_city_weather(city, past_days, session=session)
                rows = parse_response(city, payload)
                logger.info("%s: %d rows fetched from Open-Meteo", city["name"], len(rows))
            except ExtractionError as exc:
                logger.error("Extraction failed: %s", exc)
                failures[city["name"]] = str(exc)
                if not use_mock_on_failure:
                    continue
                logger.warning("%s: using mock data (USE_MOCK_ON_FAILURE=true)", city["name"])
                rows = generate_mock_rows(city, past_days)
            all_rows.extend(rows)

    conn = get_connection()
    try:
        ensure_table(conn)
        inserted = load_rows(conn, all_rows)
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("Failed to load data into raw.raw_weather_hourly")
        raise
    finally:
        conn.close()

    logger.info(
        "Load complete: %d rows processed, %d inserted, %d already present",
        len(all_rows), inserted, len(all_rows) - inserted,
    )

    if failures and not use_mock_on_failure:
        # Successful cities were loaded. Fail the task so Airflow can retry and issue an alert.
        raise ExtractionError(f"Extraction failed for {len(failures)} cities: {failures}")

    return {
        "rows_processed": len(all_rows),
        "rows_inserted": inserted,
        "failed_cities": sorted(failures),
    }


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, stream=sys.stdout,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    print(run_extract_load())
