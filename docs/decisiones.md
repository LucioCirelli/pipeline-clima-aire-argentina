# Decisiones de diseño

| Decisión | Por qué | Alternativa descartada |
|---|---|---|
| **Open-Meteo** (Historical Forecast + Air Quality) | Gratis y sin API key. Acepta varias coordenadas y un rango de fechas por request, y tiene historia de años, así que los backfills son reales. | APIs con key o sin historia: complican los backfills y la gestión de secretos. |
| **pandas** para Bronze → Silver | Son 240 filas nuevas por día y fuente. Un DataFrame alcanza y se testea fácil. | Spark: sobredimensionado para este volumen. Las capas serían las mismas si creciera. |
| **Parquet local + INSERT multi-fila** a Redshift | No hace falta un bucket ni un rol IAM, y a este volumen la carga tarda segundos. | `COPY` desde S3: es el paso natural si el volumen crece, escribiendo Silver en S3. |
| **Reemplazo de ventana** (DELETE + INSERT en una transacción, con LOCK) | Es idempotente: reintentos, reruns y backfills dan el mismo resultado. El LOCK serializa cargas concurrentes sobre la misma tabla. | `MERGE` / upsert: no borra filas que la API dejó de devolver. |
| **Ventana = `data_interval` + días de solapamiento** | La API corrige las horas recientes. Reprocesar 2 días más toma esas correcciones sin depender de la fecha actual. | Usar la fecha actual: rompe los backfills y los reruns. |
| **Checks de calidad antes de escribir Silver** | Un lote malo nunca llega a Silver ni al warehouse, y la falla se ve en Airflow y en Slack. | Validar después de cargar: los datos malos ya quedarían visibles. |
| **Un schema con prefijos por capa** | El usuario del warehouse no puede crear schemas. `generate_schema_name` fuerza a dbt a usar el schema del perfil. | Un schema por capa: requiere permisos que no tenemos. |
| **UTC en el almacenamiento, día local en el negocio** | Los datos de la API y las ventanas de Airflow están en UTC. Los usuarios piensan en días locales. | Guardar en hora local: complica el cálculo de ventanas. |
| **Hecho incremental por `ingestado_en`** | Reprocesa cualquier hora recargada en raw, de cualquier fecha (correcciones y cargas históricas), sin recalcular todo. Un margen de 24 h cubre cargas concurrentes que terminan fuera de orden. | Filtrar por `medido_en` reciente: se pierden los backfills de fechas viejas. |
| **SCD2 con `dbt snapshot` (estrategia timestamp)** | El trigger de la base auxiliar mantiene `actualizado_en`. Es la forma estándar y auditable de versionar una dimensión. | Estrategia `check` por columnas: es más frágil si se agregan atributos. |
| **Desactivar ciudades en lugar de borrarlas** | Conserva la historia, y el raw solo se reemplaza para las ciudades de cada lote. | Borrado físico: dejaría mediciones huérfanas. |
| **Airflow 3.4 con LocalExecutor** | Es la versión actual, con Assets y Task SDK. Un solo nodo alcanza para este volumen. | CeleryExecutor: suma Redis y workers sin ningún beneficio acá. |
| **Asset `raw_clima_aire` entre DAGs** | La ingesta y la transformación quedan desacopladas: dbt corre cuando hay datos nuevos, venga de la corrida diaria o de una carga histórica. | Un solo DAG: mezcla responsabilidades y un backfill dispararía dbt por cada día. |
| **dbt en un virtualenv propio + Cosmos** | Evita conflictos de dependencias con Airflow. Cosmos da una tarea por modelo con sus tests, para reintentos y diagnóstico finos. | `BashOperator` con `dbt build`: una sola tarea opaca. |
| **Un thread y un pool de 1 slot para dbt** | En Redshift, crear vistas en paralelo se bloqueaba: 12 minutos contra segundos en serie. | Paralelismo de dbt: más lento en este cluster. |
| **Carga histórica como DAG propio** | Reusa los mismos pasos en tramos de 31 días, en paralelo acotado, y dispara dbt una sola vez. 6 meses cargan en unos 2 minutos. | `airflow backfill` del DAG diario: 180 corridas y 180 ejecuciones de dbt. |
| **Warehouse intercambiable (Redshift / Postgres)** | El mismo código y los mismos modelos corren en Postgres. Así CI ejecuta la carga y el `dbt build` completos sin credenciales, y además verifica que el SQL sea portable. | Mockear el warehouse: no prueba el SQL real. |
| **Credenciales como Connections por variables de entorno** | Viven solo en el `.env`. Cosmos arma el perfil de dbt desde la misma Connection. | Credenciales en `profiles.yml` o en la base de Airflow: se duplican o quedan fuera del control de versiones de la configuración. |
| **Slack por Incoming Webhook con un módulo propio** | Son unas pocas líneas con `requests`, testeadas y sin dependencias nuevas en la imagen. | Provider de Slack: agrega dependencias para una sola llamada HTTP. |
