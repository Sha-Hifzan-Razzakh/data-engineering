# Airflow 3 image for Epic 1: official image + OpenLineage, Postgres and HTTP providers + this repo.
# Build context is the repo root (see docker-compose.airflow.yml).
ARG AIRFLOW_VERSION=3.4.1
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
ENV CONSTRAINTS_URL=https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt

USER airflow

# Providers pinned by the official constraints file so they match the Airflow release.
RUN pip install --no-cache-dir \
      "apache-airflow==${AIRFLOW_VERSION}" \
      apache-airflow-providers-openlineage \
      apache-airflow-providers-postgres \
      apache-airflow-providers-http \
      --constraint "${CONSTRAINTS_URL}"

# The shared library and epic code, importable from DAGs as de_core and e1.
COPY --chown=airflow:root pyproject.toml /opt/repo/pyproject.toml
COPY --chown=airflow:root de_core /opt/repo/de_core
COPY --chown=airflow:root e1 /opt/repo/e1
RUN pip install --no-cache-dir /opt/repo
