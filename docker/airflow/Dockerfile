FROM apache/airflow:3.4.0-python3.12

# dbt vive en su propio virtualenv para que sus dependencias no choquen con las de Airflow.
USER root
RUN python -m venv /opt/dbt_venv && chown -R airflow: /opt/dbt_venv
USER airflow
RUN /opt/dbt_venv/bin/pip install --no-cache-dir \
        dbt-core==1.12.8 dbt-redshift==1.11.2 dbt-postgres==1.11.0

# Lo que cambia poco va primero para aprovechar la caché de capas.
COPY --chown=airflow:0 pyproject.toml README.md /opt/pipeline/
COPY --chown=airflow:0 src /opt/pipeline/src
# Las dependencias del paquete ya vienen en la imagen de Airflow con versiones compatibles;
# --no-deps evita que pip las cambie y rompa los constraints de Airflow.
RUN pip install --no-cache-dir --no-deps /opt/pipeline && pip check
