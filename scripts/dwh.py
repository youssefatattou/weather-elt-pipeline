"""Utilidades de conexión al data warehouse (PostgreSQL)."""
from __future__ import annotations

import os

import psycopg2


def get_connection():
    """Abre una conexión usando variables de entorno (sin credenciales hardcodeadas)."""
    return psycopg2.connect(
        host=os.environ["DWH_HOST"],
        port=os.environ.get("DWH_PORT", "5432"),
        dbname=os.environ["DWH_DB"],
        user=os.environ["DWH_USER"],
        password=os.environ["DWH_PASSWORD"],
        connect_timeout=10,
    )
