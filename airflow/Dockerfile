FROM apache/airflow:3.4.1-python3.12
USER root
RUN mkdir -p /opt/lakehouse-venv /opt/lakehouse/data && chown -R airflow:0 /opt/lakehouse-venv /opt/lakehouse
USER airflow
WORKDIR /opt/lakehouse
COPY --chown=airflow:0 pyproject.toml README.md ./
COPY --chown=airflow:0 src ./src
COPY --chown=airflow:0 dbt ./dbt
COPY --chown=airflow:0 airflow/dags /opt/airflow/dags
RUN python -m venv /opt/lakehouse-venv && /opt/lakehouse-venv/bin/pip install --no-cache-dir -e .
