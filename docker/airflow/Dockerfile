FROM apache/airflow:3.3.0-python3.11

COPY --chown=airflow:root pyproject.toml /opt/etl-src/
COPY --chown=airflow:root pipelines /opt/etl-src/pipelines
RUN pip install --no-cache-dir "/opt/etl-src"

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root pipelines /opt/airflow/pipelines

ENV PYTHONPATH=/opt/airflow
