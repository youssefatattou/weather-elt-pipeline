#!/bin/bash
# Se ejecuta SOLO la primera vez que se crea el volumen de postgres_dwh.
# Crea los esquemas de las capas y un rol de solo lectura para Metabase.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE SCHEMA IF NOT EXISTS raw;
  CREATE SCHEMA IF NOT EXISTS staging;
  CREATE SCHEMA IF NOT EXISTS marts;

  CREATE ROLE ${BI_READONLY_USER} LOGIN PASSWORD '${BI_READONLY_PASSWORD}';
  GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${BI_READONLY_USER};
  GRANT USAGE ON SCHEMA raw, staging, marts TO ${BI_READONLY_USER};
  GRANT SELECT ON ALL TABLES IN SCHEMA raw, staging, marts TO ${BI_READONLY_USER};
  ALTER DEFAULT PRIVILEGES FOR ROLE ${POSTGRES_USER} IN SCHEMA raw, staging, marts
    GRANT SELECT ON TABLES TO ${BI_READONLY_USER};
EOSQL
