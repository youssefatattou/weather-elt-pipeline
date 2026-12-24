"""Post-load validation: the raw layer must contain recent data before dbt runs."""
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
    """The raw layer does not meet the minimum requirements to proceed."""


def validate_raw_table(conn, max_age_hours: int = 30, min_rows: int = 1) -> dict:
    try:
        with conn.cursor() as cur:
            cur.execute(QUERY, (max_age_hours,))
            total, recent, mock, last = cur.fetchone()
    except psycopg2.errors.UndefinedTable as exc:
        conn.rollback()
        raise DataValidationError(
            "Table raw.raw_weather_hourly does not exist. Check the extract_load task."
        ) from exc

    if total == 0:
        raise DataValidationError("raw.raw_weather_hourly is empty (count = 0).")
    if recent < min_rows:
        raise DataValidationError(
            f"Too few recent rows: {recent} ingested in the last {max_age_hours} hours "
            f"(last ingestion: {last}). Check the extract_load logs and API status."
        )
    if mock:
        logger.warning("The table contains %d rows with source='mock'.", mock)

    result = {"total_rows": total, "recent_rows": recent, "mock_rows": mock}
    logger.info("Validation passed: %s (last ingestion: %s)", result, last)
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
        logger.error("Validation failed: %s", err)
        sys.exit(1)
