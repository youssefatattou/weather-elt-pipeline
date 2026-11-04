"""Extracción desde Open-Meteo y carga idempotente en la capa raw de PostgreSQL.

- Reintentos con backoff exponencial + jitter ante errores transitorios.
- Logging estándar (visible en la UI de Airflow).
- Idempotente: PRIMARY KEY (city, observed_at) + ON CONFLICT DO NOTHING.
- Fallback opcional a datos sintéticos (USE_MOCK_ON_FAILURE=true) solo para desarrollo.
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

# Si modificas esta lista, actualiza el test accepted_values de city_name en dbt.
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
    """Fallo al extraer o interpretar datos de la API."""


class RetryableError(Exception):
    """Error transitorio que justifica un reintento."""


# ------------------------------------------------------------------ extracción
def fetch_city_weather(
    city: dict[str, Any],
    past_days: int,
    session: requests.Session | None = None,
    max_retries: int = 4,
    base_delay: float = 2.0,
    timeout: int = 30,
) -> dict[str, Any]:
    """Descarga el JSON de una ciudad con reintentos y backoff exponencial."""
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
                    f"{city['name']}: agotados {max_retries} intentos ({exc})"
                ) from exc
            delay = base_delay * 2 ** (attempt - 1) + random.uniform(0, 1)
            logger.warning(
                "%s: intento %d/%d falló (%s). Reintentando en %.1fs",
                city["name"], attempt, max_retries, exc, delay,
            )
            time.sleep(delay)
        except requests.RequestException as exc:  # 4xx u otros: no se reintenta
            raise ExtractionError(f"{city['name']}: error no recuperable ({exc})") from exc
    raise ExtractionError(f"{city['name']}: sin respuesta")  # pragma: no cover


def parse_response(
    city: dict[str, Any], payload: dict[str, Any], now: datetime | None = None
) -> list[tuple]:
    """Convierte el JSON columnar de Open-Meteo en filas; descarta horas futuras y nulos."""
    now = now or datetime.now(timezone.utc)
    try:
        hourly = payload["hourly"]
        times = hourly["time"]
        series = {v: hourly[v] for v in HOURLY_VARS}
    except (KeyError, TypeError) as exc:
        raise ExtractionError(f"{city['name']}: respuesta inesperada, falta {exc}") from exc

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
    """Datos sintéticos deterministas por (ciudad, hora): solo para desarrollo."""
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


# ------------------------------------------------------------------------ carga
def ensure_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)


def load_rows(conn, rows: list[tuple]) -> int:
    """Inserta filas ignorando duplicados. Devuelve el número de filas realmente nuevas."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        inserted = execute_values(cur, INSERT_SQL, rows, page_size=500, fetch=True)
    return len(inserted)


# ------------------------------------------------------------------ orquestación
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
                logger.info("%s: %d filas extraídas de Open-Meteo", city["name"], len(rows))
            except ExtractionError as exc:
                logger.error("FALLO de extracción: %s", exc)
                failures[city["name"]] = str(exc)
                if not use_mock_on_failure:
                    continue
                logger.warning("%s: usando datos MOCK (USE_MOCK_ON_FAILURE=true)", city["name"])
                rows = generate_mock_rows(city, past_days)
            all_rows.extend(rows)

    conn = get_connection()
    try:
        ensure_table(conn)
        inserted = load_rows(conn, all_rows)
        conn.commit()
    except Exception:
        conn.rollback()
        logger.exception("Error cargando datos en raw.raw_weather_hourly")
        raise
    finally:
        conn.close()

    logger.info(
        "Carga completada: %d filas procesadas, %d nuevas, %d ya existían",
        len(all_rows), inserted, len(all_rows) - inserted,
    )

    if failures and not use_mock_on_failure:
        # Se cargó lo que sí funcionó, pero la tarea falla para que Airflow reintente y alerte.
        raise ExtractionError(f"Fallaron {len(failures)} ciudad(es): {failures}")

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
