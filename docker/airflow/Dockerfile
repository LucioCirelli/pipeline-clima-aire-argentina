FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt

# dbt vive en su propio virtualenv para que sus dependencias no choquen con las de Airflow.
USER root
RUN python -m venv /opt/dbt_venv && chown -R airflow: /opt/dbt_venv
USER airflow
RUN /opt/dbt_venv/bin/pip install --no-cache-dir \
        dbt-core==1.12.8 dbt-redshift==1.11.2 dbt-postgres==1.11.0

# Cosmos (dbt -> tareas de Airflow) respetando los constraints oficiales de Airflow.
RUN pip install --no-cache-dir astronomer-cosmos==1.16.0 --constraint "${AIRFLOW_CONSTRAINTS}"

# El código del pipeline cambia más seguido: va al final para aprovechar la caché de capas.
COPY --chown=airflow:0 pyproject.toml README.md /opt/pipeline/
COPY --chown=airflow:0 src /opt/pipeline/src
# Las dependencias del paquete ya vienen en la imagen de Airflow con versiones compatibles;
# --no-deps evita que pip las cambie y pip check confirma que se cumplen.
RUN pip install --no-cache-dir --no-deps /opt/pipeline && pip check
