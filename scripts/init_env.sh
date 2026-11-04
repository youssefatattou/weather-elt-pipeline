#!/usr/bin/env bash
# Genera un .env con claves y contraseñas aleatorias a partir de .env.example.
# Uso: ./scripts/init_env.sh
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -f .env ]; then echo "⚠️  .env ya existe; no se sobrescribe."; exit 1; fi
cp .env.example .env

rand_hex() { python3 -c "import secrets;print(secrets.token_hex($1))"; }
set_var()  { sed -i.bak "s|^$1=.*|$1=$2|" .env; }

set_var AIRFLOW_FERNET_KEY "$(python3 -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())")"
set_var AIRFLOW_WEBSERVER_SECRET_KEY "$(rand_hex 32)"
for v in AIRFLOW_DB_PASSWORD DWH_PASSWORD BI_READONLY_PASSWORD METABASE_DB_PASSWORD; do
  set_var "$v" "$(rand_hex 12)"
done
if [ "$(uname -s)" = "Linux" ]; then set_var AIRFLOW_UID "$(id -u)"; fi
rm -f .env.bak

echo "✅ .env generado. Usuario Airflow: admin / contraseña: ver AIRFLOW_ADMIN_PASSWORD en .env"
