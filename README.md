# 🌦️ Weather ELT Pipeline

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.9.3-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.3-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green.svg)

Pipeline **ELT de extremo a extremo**, reproducible con un solo comando (`docker compose up -d`): extrae datos meteorológicos horarios de la API pública [Open-Meteo](https://open-meteo.com/) (sin API key), los carga en PostgreSQL, los transforma con **dbt** y los visualiza en **Metabase**, todo orquestado por **Apache Airflow**.

## ✨ Qué lo hace interesante

- **Idempotente**: `PRIMARY KEY (city, observed_at)` + `ON CONFLICT DO NOTHING`; puedes relanzar el DAG sin duplicar datos.
- **Extracción robusta**: reintentos con *backoff* exponencial + *jitter*, logs legibles en Airflow y fallo explícito (nada falla en silencio). Fallback opcional a datos *mock* para desarrollo.
- **Calidad de datos en dos niveles**: validación post-carga (`validate_raw`) y tests de dbt (`unique`, `not_null`, `accepted_values`, `relationships`, rangos y frescura con `dbt_utils.recency`).
- **Seguridad**: cero credenciales hardcodeadas (`.env`), y Metabase accede al DWH con un **rol de solo lectura**.
- **Reproducible**: todas las imágenes con versión fija; dbt en un *virtualenv* aislado dentro de la imagen de Airflow.

## 🏗️ Arquitectura

```mermaid
flowchart LR
    A[Open-Meteo API] -->|requests + reintentos| B[Python extract_load]
    B -->|INSERT ... ON CONFLICT DO NOTHING| C[(PostgreSQL DWH<br/>schema raw)]
    C --> V{validate_raw}
    V -->|OK| D[dbt run<br/>staging → marts]
    D --> E[(PostgreSQL DWH<br/>staging / marts)]
    E --> F[dbt test]
    E --> G[Metabase]
    subgraph Airflow DAG @daily
      B
      V
      D
      F
    end
```

```
Fuente → Python → Postgres (raw) → dbt (staging → marts) → Metabase
                 └──────────── orquestado por Airflow ────────────┘
```

## 📋 Prerrequisitos

- [Docker](https://docs.docker.com/get-docker/) y Docker Compose v2 (`docker compose version`).
- ~4 GB de RAM libres para los contenedores.
- **API Key**: no hace falta. Open-Meteo es gratuita para uso no comercial y no requiere registro.
- (Windows) usar WSL2.

## 🚀 Instalación y ejecución

```bash
# 1. Clonar
git clone https://github.com/<tu-usuario>/weather-elt-pipeline.git
cd weather-elt-pipeline

# 2. Configurar variables (edita contraseñas y, en Linux, AIRFLOW_UID=$(id -u))
cp .env.example .env
#    Alternativa: genera .env con secretos aleatorios
#    ./scripts/init_env.sh

# 3. Levantar todo (la primera vez construye la imagen de Airflow + dbt: ~3-5 min)
docker compose up -d

# Seguir el arranque
docker compose ps
```

> 🔑 **Claves de Airflow**: `.env.example` incluye una `AIRFLOW_FERNET_KEY` de ejemplo. Genera la tuya con
> `python3 -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"` (o usa `./scripts/init_env.sh`).

### Acceso a los servicios

| Servicio | URL | Credenciales por defecto |
|---|---|---|
| **Airflow** | http://localhost:8080 | `admin` / `admin_change_me` (variables `AIRFLOW_ADMIN_*`) |
| **Metabase** | http://localhost:3000 | Se crea en el asistente inicial (ver abajo) |
| **PostgreSQL DWH** | `localhost:5433` | `DWH_USER` / `DWH_PASSWORD` del `.env` |

El DAG `weather_elt_pipeline` se crea **activado** y, con `catchup=False`, lanza una ejecución al arrancar. Puedes lanzarlo manualmente desde la UI (▶ *Trigger DAG*) y ver cada tarea en verde: `extract_load → validate_raw → dbt_run → dbt_test`.

### Configurar Metabase y crear un dashboard

1. Abre http://localhost:3000 (el primer arranque tarda 1-2 min). Completa el asistente: idioma, cuenta de administrador y, cuando pregunte por tus datos, pulsa **“Añadiré mis datos más tarde”**.
2. **Configuración (⚙️) → Admin → Databases → Add database → PostgreSQL**:
   - **Host:** `postgres_dwh` ← *nombre del servicio, no `localhost`*
   - **Port:** `5432` (puerto interno del contenedor)
   - **Database name:** valor de `DWH_DB` (`weather_dwh`)
   - **Username / Password:** `BI_READONLY_USER` / `BI_READONLY_PASSWORD` del `.env`
   - Guarda y pulsa **Sync database schema now**.
3. **Nuevo → Pregunta → Datos sin procesar →** *Weather DWH* → esquema `marts` → tabla **Agg Weather Daily**.
4. **Resumir:** *Promedio de* `Temp Avg C`, agrupado por `Observed Date` y `City Name`. Visualización: **Línea**. Guarda.
5. **Nuevo → Panel (Dashboard)**, añade la pregunta y guarda. Más ideas en [`metabase/example_questions.sql`](metabase/example_questions.sql).

## 🗂️ Estructura del proyecto

```
weather-elt-pipeline/
├── docker-compose.yml          # 3 Postgres + Airflow (init/web/scheduler) + Metabase
├── .env.example                # Variables documentadas (copiar a .env)
├── dags/
│   └── weather_elt_dag.py      # DAG @daily: extract_load → validate_raw → dbt_run → dbt_test
├── scripts/
│   ├── extract_load.py         # Extracción (Open-Meteo) + carga idempotente en raw
│   ├── validate_raw.py         # Validación post-carga (count > 0 y filas recientes)
│   ├── dwh.py                  # Conexión a Postgres vía variables de entorno
│   └── init_env.sh             # Genera .env con secretos aleatorios
├── dbt/
│   ├── dbt_project.yml  profiles.yml  packages.yml
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── staging/            # _sources.yml, stg_weather_hourly (+ tests)
│       └── marts/              # dim_city, fct_weather_hourly, agg_weather_daily (+ tests)
├── docker/
│   ├── airflow/                # Dockerfile (Airflow 2.9.3 + dbt en venv) y requirements-dbt.txt
│   └── postgres_dwh/init/      # Crea esquemas raw/staging/marts y rol de solo lectura
├── metabase/example_questions.sql
├── tests/                      # pytest: extracción, validación e integridad del DAG
├── .github/workflows/ci.yml    # CI: tests + `docker compose config`
├── Makefile  LICENSE  README.md  .gitignore
```

## 🔧 Detalles técnicos

### Capas de datos

| Capa | Esquema | Contenido |
|---|---|---|
| **raw** | `raw` | `raw_weather_hourly`: columnas planas tal como llegan de la API + `source` e `ingested_at`. PK `(city, observed_at)`. Creada por Python (`CREATE TABLE IF NOT EXISTS`). |
| **staging** | `staging` (vista) | `stg_weather_hourly`: renombrado, *casteo* de tipos, clave sustituta y **deduplicación** con `ROW_NUMBER()`. |
| **marts** | `marts` (tabla) | `dim_city` (dimensión), `fct_weather_hourly` (hechos) y `agg_weather_daily` (media/mín/máx diaria por ciudad). |

### Lógica del DAG

1. **`extract_load`**: pide `WEATHER_PAST_DAYS` (por defecto 2) días de datos horarios para 5 ciudades, descarta horas futuras y nulos, e inserta con `ON CONFLICT DO NOTHING`. Si una ciudad falla tras los reintentos, se cargan las demás y la tarea **falla** para que Airflow reintente (2 reintentos, 5 min de espera). Con `USE_MOCK_ON_FAILURE=true` se usan datos sintéticos (`source='mock'`) en su lugar.
2. **`validate_raw`**: falla con un mensaje claro si la tabla no existe, está vacía o no tiene filas ingestadas en las últimas `VALIDATION_MAX_AGE_HOURS` (30 h por defecto). Se usa una ventana en lugar de “filas de *esta* ejecución” para que relanzar el DAG manualmente el mismo día (cuando todo es duplicado y se ignora) no produzca falsos errores.
3. **`dbt_run`**: `dbt deps && dbt run`.
4. **`dbt_test`**: `dbt test`.

`schedule="@daily"`, `catchup=False`, `max_active_runs=1`.

### Tests

- **dbt**: `unique`, `not_null`, `accepted_values` (ciudad y fuente), `relationships` (hechos → dimensión), `dbt_utils.accepted_range` (temperatura y humedad), `dbt_utils.unique_combination_of_columns` y frescura con `dbt_utils.recency` (+ `source freshness` declarado).
- **Python** (`pytest`): reintentos/backoff, parseo, errores 4xx, validación y estructura del DAG.

```bash
pip install -r requirements-dev.txt && pytest -q
# o dentro del contenedor, donde también se ejecuta el test de integridad del DAG:
docker compose exec airflow_scheduler bash -c "pip install --user -q pytest && python -m pytest -q /opt/airflow/tests"
```

> Los tests del DAG necesitan Airflow; en local se omiten automáticamente si no está instalado.

### Variables principales (`.env`)

| Variable | Descripción |
|---|---|
| `AIRFLOW_UID` | UID del usuario del contenedor (en Linux: `id -u`) |
| `AIRFLOW_ADMIN_USER/PASSWORD` | Usuario admin de la UI de Airflow |
| `DWH_*` | Base, usuario, contraseña y puerto expuesto del DWH |
| `BI_READONLY_*` | Rol de solo lectura para Metabase |
| `USE_MOCK_ON_FAILURE` | `true` para usar datos *mock* si la API falla (solo desarrollo) |
| `WEATHER_PAST_DAYS` | Días hacia atrás pedidos a la API en cada ejecución |

## 🛠️ Troubleshooting

1. **Puerto 8080 (o 3000/5433) ocupado** — `Bind for 0.0.0.0:8080 failed: port is already allocated`.
   Cambia `AIRFLOW_WEBSERVER_PORT=8081` en `.env` (el mapeo del compose es `"${AIRFLOW_WEBSERVER_PORT:-8080}:8080"`) y ejecuta `docker compose up -d`. Igual con `METABASE_PORT` y `DWH_HOST_PORT`.

2. **`PermissionError` en `logs/`, `dags/` o `dbt/`** — los contenedores escriben en carpetas montadas.
   En Linux establece `AIRFLOW_UID=$(id -u)` en `.env` y recrea: `docker compose down && docker compose up -d`. Si Docker creó `logs/` como root: `sudo chown -R $(id -u):0 logs dbt`.

3. **dbt no encuentra `profiles.yml`** (`Could not find profile named 'weather_elt'` / `profiles.yml not found`).
   Comprueba que el volumen `./dbt:/opt/airflow/dbt` está montado y que existe `DBT_PROFILES_DIR=/opt/airflow/dbt`. Verifícalo con:
   `docker compose exec airflow_scheduler bash -c 'ls $DBT_PROFILES_DIR && /home/airflow/dbt_venv/bin/dbt debug --project-dir $DBT_PROFILES_DIR'`.

4. **Metabase no conecta a Postgres** (`Connection refused` / `UnknownHost`).
   Usa como *host* el nombre del servicio **`postgres_dwh`** y el puerto interno **`5432`**, no `localhost` ni `5433` (esos son para conectar desde tu máquina). Usa el usuario `BI_READONLY_USER`.

5. **`role "metabase_ro" does not exist` / cambios en `BI_READONLY_*` no se aplican** — los scripts de `docker/postgres_dwh/init` solo corren al crear el volumen.
   Resetea con `docker compose down -v` (⚠️ borra todos los datos) y vuelve a levantar.

6. **`extract_load` falla por la API** — revisa el log de la tarea en Airflow (verás cada reintento). Para desarrollo sin internet/API, pon `USE_MOCK_ON_FAILURE=true` en `.env` y `docker compose up -d`.

7. **`dbt deps` falla** — necesita salida a internet desde el contenedor para descargar `dbt_utils` (hub.getdbt.com).

8. **Los contenedores tardan en estar `healthy`** — Metabase tarda 1-2 min en el primer arranque; revisa `docker compose logs -f metabase`.

## 🧹 Operación

```bash
docker compose down          # parar (conserva datos)
docker compose down -v       # parar y BORRAR volúmenes
docker compose logs -f airflow_scheduler
```

## 📄 Licencia

Distribuido bajo licencia **MIT**. Ver [`LICENSE`](LICENSE).
