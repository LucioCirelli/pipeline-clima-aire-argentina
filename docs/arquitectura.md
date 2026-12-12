# Arquitectura

## Linaje

```mermaid
flowchart LR
    subgraph Fuentes
        A1[Historical Forecast API]
        A2[Air Quality API]
        AUX[(aux-db.ciudades)]
    end
    subgraph "Data lake local (./data)"
        B[/"bronze/fuente/inicio_fin.json"/]
        S[/"silver/fuente/fecha=AAAA-MM-DD/data.parquet"/]
    end
    subgraph Warehouse
        R1[(raw_clima_horario)]
        R2[(raw_aire_horario)]
        R3[(raw_ciudades)]
        SNAP[snap_ciudades]
        STG[stg_clima_horario<br/>stg_aire_horario]
        INT[int_mediciones_horarias]
        DC[dim_ciudad]
        DF[dim_fecha]
        F[fact_mediciones_horarias]
        M[mart_clima_diario_ciudad<br/>mart_ranking_calidad_aire<br/>mart_alertas_aire]
    end
    A1 --> B
    A2 --> B
    B --> S
    S --> R1
    S --> R2
    AUX --> R3 --> SNAP --> DC
    R1 --> STG
    R2 --> STG
    STG --> INT --> F
    INT --> DF
    DC --> F
    DF --> M
    F --> M
    DC --> M
```

## Corrida diaria (`ingesta_clima_aire`)

```
calcular_ventana ─┐
sincronizar_catalogo ─┬─ extraer_clima → transformar_y_validar_clima → cargar_clima ─┐
                      └─ extraer_aire  → transformar_y_validar_aire  → cargar_aire  ─┴─ publicar_raw
```

1. **Ventana.** Usa el `data_interval` de la corrida, que es un día UTC, y lo extiende
   `dias_solapamiento` días hacia atrás. Una corrida manual sin fecha lógica procesa el último día
   completo. Nunca se usa la fecha actual para decidir qué procesar.
2. **Catálogo.** Lee `ciudades` de la base auxiliar, lo replica en `raw_ciudades` y devuelve las
   ciudades activas.
3. **Bronze.** Guarda una sola request por fuente con todas las ciudades. Las respuestas se
   escriben tal cual llegaron, junto con `run_id`, `ingested_at`, la ventana y las ciudades
   pedidas. Ante 429/5xx o errores de red reintenta con backoff exponencial.
4. **Calidad y Silver.** Aplana, renombra, tipa, filtra la ventana y deduplica. Después corren
   los checks: claves nulas, completitud por ciudad y por día, duplicados, rangos físicos y
   columnas vacías. Si alguno falla, la tarea falla y Silver conserva la última versión válida.
   Si pasan, se escribe un Parquet por día, de forma atómica.
5. **Raw.** En una transacción: `LOCK TABLE`, `DELETE` de la ventana para las ciudades del lote
   e `INSERT` multi-fila. Si algo falla hay rollback y la tabla queda como estaba.
6. **Asset.** `publicar_raw` actualiza `raw_clima_aire` y eso dispara `transformacion_dbt`.

Los reintentos se definen en `default_args` (2 reintentos cada 20 s). Si una tarea agota sus
reintentos, el callback de fallo avisa por Slack.

## Transformación (`transformacion_dbt`)

Cosmos renderiza el proyecto dbt como un grupo de tareas: una por modelo o snapshot, seguida de
sus tests. Los tests de las fuentes `raw_*` y los que cruzan modelos tienen su propia tarea. Si
un test falla, solo se frenan los modelos que dependen de él.

Todas las tareas de dbt comparten el pool `dbt_warehouse`, que tiene un solo slot, y el perfil
usa un thread. En Redshift, crear vistas en paralelo sobre las mismas tablas se bloqueaba: un
build tardaba 12 minutos contra segundos en serie.

Después de dbt, `es_cierre_de_semana` revisa el último día cargado. Si es un domingo que todavía
no se reportó, `reporte_semanal` publica en Slack el ranking de los últimos 7 días.

## Idempotencia por capa

| Capa | Mecanismo |
|---|---|
| Bronze | Un archivo por fuente y ventana. Re-ejecutar lo reemplaza. |
| Silver | Una partición por día, que se reemplaza con escritura atómica. |
| Raw | `DELETE` de la ventana + `INSERT` en la misma transacción, con `LOCK TABLE`. |
| Hecho | Incremental `delete+insert` por `medicion_key` (hash de ciudad y hora). |
| Marts | Tablas y vistas recalculadas en cada corrida. |

Correr el mismo día dos veces deja los mismos conteos. Lo verifican
`tests/integration/test_load_postgres.py` y `tests/e2e/test_pipeline_e2e.py`.

## Infraestructura

`docker-compose.yml` parte del archivo oficial de Airflow 3.4. Cambios respecto del original:

- LocalExecutor (sin Redis ni workers de Celery).
- La imagen propia de `docker/airflow/Dockerfile`, con el paquete `clima_aire` y dbt en
  `/opt/dbt_venv`.
- El servicio `aux-db`: Postgres 16 con el catálogo, expuesto en el puerto 5434.
- Las Connections, que salen del `.env` como `AIRFLOW_CONN_*`, y la importación de Variables y
  del pool en `airflow-init`.
- Secretos obligatorios: JWT, Fernet, la contraseña de la base auxiliar y las credenciales del
  warehouse.
