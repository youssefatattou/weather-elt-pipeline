"""Validación post-carga: la capa raw debe contener datos recientes antes de ejecutar dbt."""
from __future__ import annotations

import logging
import os
import sys

import psycopg2.errors

from dwh import get_connection

logger = logging.getLogger(__name__)

QUERY = """
SELECT COUNT(*)                                                          AS total_rows,
       COUNT(*) FILTER (WHERE ingested_at >= now() - make_interval(hours => %s)) AS recent_rows,
       COUNT(*) FILTER (WHERE source = 'mock')                           AS mock_rows,
       MAX(ingested_at)                                                  AS last_ingested_at
FROM raw.raw_weather_hourly
"""


class DataValidationError(Exception):
    """La capa raw no cumple los requisitos mínimos para continuar."""


def validate_raw_table(conn, max_age_hours: int = 30, min_rows: int = 1) -> dict:
    try:
        with conn.cursor() as cur:
            cur.execute(QUERY, (max_age_hours,))
            total, recent, mock, last = cur.fetchone()
    except psycopg2.errors.UndefinedTable as exc:
        conn.rollback()
        raise DataValidationError(
            "La tabla raw.raw_weather_hourly no existe: la extracción no llegó a cargar nada."
        ) from exc

    if total == 0:
        raise DataValidationError("raw.raw_weather_hourly está VACÍA (count = 0).")
    if recent < min_rows:
        raise DataValidationError(
            f"No hay filas nuevas: 0 filas ingestadas en las últimas {max_age_hours}h "
            f"(última ingesta: {last}). Revisa los logs de extract_load / estado de la API."
        )
    if mock:
        logger.warning("Atención: la tabla contiene %d filas con source='mock'.", mock)

    result = {"total_rows": total, "recent_rows": recent, "mock_rows": mock}
    logger.info("Validación OK: %s (última ingesta: %s)", result, last)
    return result


def run_validation() -> dict:
    max_age = int(os.environ.get("VALIDATION_MAX_AGE_HOURS", "30"))
    conn = get_connection()
    try:
        return validate_raw_table(conn, max_age_hours=max_age)
    finally:
        conn.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s | %(levelname)s | %(message)s")
    try:
        print(run_validation())
    except DataValidationError as err:
        logger.error("VALIDACIÓN FALLIDA: %s", err)
        sys.exit(1)
