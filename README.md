# pipeline-clima-aire-argentina

[![CI](https://github.com/LucioCirelli/pipeline-clima-aire-argentina/actions/workflows/ci.yml/badge.svg)](https://github.com/LucioCirelli/pipeline-clima-aire-argentina/actions/workflows/ci.yml)

Pipeline ELT diario de clima y calidad del aire de 10 ciudades de Argentina. Extrae dos APIs de
Open-Meteo, guarda las respuestas crudas y en Parquet, las carga en Redshift y las modela con dbt
en un esquema estrella con historial SCD2. Lo orquesta Airflow 3.

**Demo en video:** [ver en Drive](https://drive.google.com/file/d/1SyIJlH45G2Qp8paK1f5MmEBs6C3dWvHP/view?usp=sharing)

Responde preguntas como:

- ¿Qué ciudades tuvieron el peor aire en la última semana?
- ¿Qué días se superó la guía de PM2.5 de la OMS y por cuánto?
- ¿Cómo evolucionan temperatura, lluvia y viento por ciudad, día y estación?

## Arquitectura

```mermaid
flowchart LR
    AUX[(Postgres auxiliar<br/>catálogo de ciudades)] --> CAT[sincronizar_catalogo]
    API1[Open-Meteo<br/>Historical Forecast] --> EXT[extraer]
    API2[Open-Meteo<br/>Air Quality] --> EXT
    CAT --> EXT
    EXT --> BRONZE[/Bronze<br/>JSON crudo/]
    BRONZE --> QC{checks de<br/>calidad}
    QC --> SILVER[/Silver<br/>Parquet por día/]
    SILVER --> RAW[(Redshift<br/>raw_*)]
    RAW --> DBT[dbt: snapshot SCD2 → stg → int → estrella → marts]
    DBT --> SLACK[Slack:<br/>alertas y reporte semanal]
```

| DAG | Cuándo corre | Qué hace |
|---|---|---|
| `ingesta_clima_aire` | Todos los días a las 00:00 UTC | Procesa el día anterior (su `data_interval`) más 2 días de solapamiento, porque la API corrige datos recientes. Al terminar actualiza el Asset `raw_clima_aire`. |
| `transformacion_dbt` | Cuando se actualiza `raw_clima_aire` | Corre dbt con Cosmos (una tarea por modelo, seguida de sus tests). Los domingos publica el ranking semanal en Slack. |
| `carga_historica` | A demanda | Reprocesa un rango de fechas en tramos de 31 días y dispara dbt una sola vez. |

El detalle de cada capa está en [docs/arquitectura.md](docs/arquitectura.md).

## Cómo correrlo

**Antes de empezar:** Docker Desktop con al menos 4 GB de RAM y acceso a un cluster Redshift (o a un
Postgres, ver `WAREHOUSE_TYPE`). Para desarrollo: [uv](https://docs.astral.sh/uv/).

1. Clonar y crear el `.env`:

   ```bash
   git clone https://github.com/LucioCirelli/pipeline-clima-aire-argentina.git
   cd pipeline-clima-aire-argentina
   cp .env.example .env
   ```

2. Completar el `.env`:
   - `WAREHOUSE_*`: credenciales del warehouse y schema destino.
   - `AUX_DB_*`: usuario, contraseña y nombre de la base auxiliar (se crea con esos valores).
   - `AIRFLOW_JWT_SECRET` y `AIRFLOW_FERNET_KEY`: el `.env.example` muestra cómo generarlos.
   - `_AIRFLOW_WWW_USER_*`: usuario y contraseña de la UI de Airflow.
   - `SLACK_WEBHOOK_URL`: opcional. Sin webhook, las alertas solo quedan en el log.
   - En Linux, `AIRFLOW_UID` con el valor de `id -u`.

3. Verificar el warehouse (opcional, necesita uv). Prueba la conexión y los permisos creando y
   borrando una tabla de prueba:

   ```bash
   make check-warehouse
   ```

4. Levantar todo:

   ```bash
   docker compose up -d --build      # o: make up
   ```

   La primera vez tarda unos minutos. `airflow-init` crea el usuario, importa las Variables
   de [config/airflow_variables.json](config/airflow_variables.json) y crea el pool de dbt.
   La base auxiliar arranca con el catálogo de [sql/aux_db/init.sql](sql/aux_db/init.sql).

5. Entrar a <http://localhost:8080> con el usuario del paso 2.

6. Cargar la historia, por ejemplo desde el 1 de junio. Se lanza desde la UI (`carga_historica`
   → Trigger, con los parámetros `desde`/`hasta`) o por consola:

   ```bash
   make backfill DESDE=2026-06-01    # HASTA es opcional (por defecto, ayer)
   # sin make:
   docker compose exec airflow-scheduler airflow dags trigger carga_historica -c '{"desde": "2026-06-01"}'
   ```

   Al terminar se dispara `transformacion_dbt`.

7. Activar `ingesta_clima_aire` en la UI para la corrida diaria.

8. Consultar los datos (por ejemplo, con DBeaver):

   ```sql
   SELECT * FROM mart_ranking_calidad_aire ORDER BY ranking;
   SELECT * FROM mart_alertas_aire ORDER BY fecha DESC;
   SELECT ciudad_id, numero_version, poblacion, vigente_desde, vigente_hasta, es_actual
   FROM dim_ciudad ORDER BY ciudad_id, numero_version;
   ```

`make down` detiene los servicios y conserva los datos. `make help` lista todos los comandos; son
atajos, y el [Makefile](Makefile) muestra el comando equivalente de cada uno.

### Probar el historial SCD2

```bash
# Usuario y base: AUX_DB_USER y AUX_DB_NAME del .env
docker compose exec aux-db psql -U aux -d catalogo \
  -c "UPDATE ciudades SET poblacion = 1600000 WHERE ciudad_id = 'cordoba'"
make ingesta    # o Trigger de ingesta_clima_aire en la UI
```

Cuando termina `transformacion_dbt`, `dim_ciudad` muestra dos versiones de Córdoba. Las mediciones
anteriores al cambio siguen asociadas a la versión anterior.

## Configuración

Las credenciales viven solo en el `.env`, que está en el `.gitignore`. Docker Compose las
convierte en Connections de Airflow (`AIRFLOW_CONN_WAREHOUSE` y `AIRFLOW_CONN_AUX_DB`), y Cosmos
arma el perfil de dbt desde esa misma Connection.

Los parámetros de negocio son Variables de Airflow, editables desde Admin → Variables:

| Variable | Default | Uso |
|---|---|---|
| `dias_solapamiento` | `2` | Días que cada corrida vuelve a procesar hacia atrás. |
| `completitud_minima` | `0.95` | Fracción mínima de horas con datos por ciudad. Por debajo, la carga se frena. |
| `umbral_pm25` | `15` | Guía diaria de PM2.5 (µg/m³) que usan los marts y el reporte. |
| `alertas_slack_activas` | `true` | Interruptor de las alertas a Slack. |

## Modelo de datos

Todas las tablas viven en el schema configurado y cada capa se distingue por su prefijo.

| Capa | Tablas | Grano |
|---|---|---|
| Raw | `raw_clima_horario`, `raw_aire_horario`, `raw_ciudades` | Ciudad × hora UTC / ciudad |
| Snapshot | `snap_ciudades` | Versión de una ciudad |
| Staging | `stg_clima_horario`, `stg_aire_horario` (vistas) | Ciudad × hora UTC |
| Intermedia | `int_mediciones_horarias` (vista) | Ciudad × hora UTC, ambas fuentes |
| Estrella | `fact_mediciones_horarias`, `dim_ciudad` (SCD2), `dim_fecha` | **1 fila = 1 ciudad × 1 hora** |
| Marts | `mart_clima_diario_ciudad`, `mart_ranking_calidad_aire`, `mart_alertas_aire` | Ciudad × día local / ciudad / día en alerta |

Diagrama, medidas y tests en [docs/modelo.md](docs/modelo.md).

## Capacidades

- **Extracción incremental e idempotente:** cada corrida procesa su `data_interval`, nunca "hoy".
  Re-ejecutar un día reemplaza esa ventana en todas las capas sin duplicar filas. Lo cubren
  tests de integración y el test end-to-end.
- **ELT en capas:** Bronze (JSON crudo con metadatos), Silver (Parquet particionado por día),
  `raw_*` en Redshift, y staging → intermedia → estrella → marts en dbt.
- **Múltiples fuentes:** clima y calidad del aire se combinan en el mismo hecho horario.
- **Base SQL auxiliar:** el catálogo de ciudades vive en un Postgres editable. El pipeline lo
  lee en cada corrida y solo extrae las ciudades activas.
- **Historial SCD2:** `dbt snapshot` versiona el catálogo y el hecho se une a la versión vigente
  en el momento de cada medición.
- **Esquema estrella y marts:** hecho horario con claves subrogadas, `dim_fecha` generada y
  marts que responden preguntas concretas.
- **Calidad en dos niveles:** checks en Python que frenan la carga (claves nulas, completitud
  por ciudad y por día, duplicados, rangos físicos), y tests de dbt (`unique`, `not_null`,
  `relationships`, tests genéricos propios, tests singulares de negocio y un unit test).
- **Alertas a Slack:** aviso cuando una tarea falla tras sus reintentos o una corrida termina
  bien, y el ranking semanal de calidad del aire. Se apagan con una Variable.
- **Carga histórica** de 6 meses en minutos, con los mismos pasos que la corrida diaria.
- **Ingeniería de software:**
  - Paquete Python tipado (mypy estricto).
  - ruff para lint y formato; docstrings obligatorias (ruff + interrogate al 100 %).
  - Decoradores `@retry` y `@log_duration`.
  - Tests unitarios, de integración y end-to-end.
  - CI en cada PR.
  - gitleaks en pre-commit y en CI.
  - Makefile.

## Calidad y tests

```bash
make check      # lint, tipos, docstrings y tests
make test-db    # Postgres efímero para integración y e2e (puerto 5433)
```

- `tests/unit`: transformaciones, ventanas, checks de calidad, decoradores, alertas.
- `tests/integration`: carga idempotente, reemplazo parcial y rollback contra Postgres.
- `tests/e2e`: corre el pipeline completo con la API mockeada, la carga y `dbt build` en
  Postgres. Lo corre dos veces y cambia una ciudad para verificar el SCD2. Necesita dbt
  (`DBT_BIN`).

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) corre todo esto en cada PR, con
Postgres como service container, y además escanea secretos.

## Estructura

| Ruta | Contenido |
|---|---|
| `src/clima_aire/open_meteo.py` | Cliente de las dos APIs: fuentes, variables, reintentos ante 429/5xx. |
| `src/clima_aire/window.py` | `Window`: rango UTC de días completos que procesa cada corrida. |
| `src/clima_aire/extract.py` | API → Bronze: respuesta cruda con metadatos de auditoría. |
| `src/clima_aire/transform.py` | Bronze → DataFrame: aplana, renombra, tipa, filtra la ventana y deduplica. |
| `src/clima_aire/quality.py` | Checks que frenan la carga si los datos no son confiables. |
| `src/clima_aire/storage.py` | Silver: Parquet particionado por día, con escritura atómica. |
| `src/clima_aire/load.py` | Silver → `raw_*`: reemplazo de la ventana en una transacción. |
| `src/clima_aire/pipeline.py` | Une los pasos anteriores; lo usan los DAGs. |
| `src/clima_aire/catalog.py` | Lectura del catálogo de ciudades. |
| `src/clima_aire/warehouse.py` | Conexión y transacciones para Redshift o Postgres. |
| `src/clima_aire/config.py` | Configuración del warehouse desde variables de entorno. |
| `src/clima_aire/alerts.py` | Mensajes y envío a Slack. |
| `src/clima_aire/decorators.py` | `@retry` y `@log_duration`. |
| `dags/` | Los tres DAGs y `clima_aire_common.py` (conexiones, rutas, tareas compartidas y callbacks). |
| `dbt/clima_aire/` | Proyecto dbt: snapshot, modelos, tests y macros. |
| `docker/airflow/Dockerfile` | Airflow 3.4 + el paquete + dbt en un virtualenv aparte. |
| `docker-compose.yml` | Airflow, su base de metadatos y la base auxiliar. |
| `sql/aux_db/init.sql` | Esquema y datos iniciales del catálogo de ciudades. |
| `config/airflow_variables.json` | Valores iniciales de las Variables. |
| `scripts/check_warehouse.py` | Diagnóstico de conexión y permisos del warehouse. |
| `tests/` | Unitarios, integración, e2e y respuestas grabadas de la API. |

## Decisiones de diseño

Resumen; el detalle y las alternativas descartadas están en [docs/decisiones.md](docs/decisiones.md).

- **pandas y no Spark:** son 240 filas nuevas por día y fuente. El diseño en capas sería el
  mismo con Spark si el volumen creciera.
- **Parquet local + INSERT por lotes** en lugar de `COPY` desde S3: el volumen diario es chico.
  Con más volumen, el paso natural es escribir Silver en S3 y usar `COPY`.
- **Un solo schema con prefijos por capa:** el usuario del warehouse no puede crear schemas.
- **Todo se guarda en UTC; la fecha de negocio es el día local (UTC-3).**
- **Hecho incremental por `ingestado_en`:** recoge las correcciones de la API y las cargas
  históricas de cualquier fecha.
- **dbt en un virtualenv propio, orquestado con Cosmos:** evita conflictos de dependencias con
  Airflow y da una tarea por modelo con sus tests.
- **Warehouse intercambiable:** el mismo código carga en Redshift o Postgres, y así los tests
  corren en CI sin credenciales.
