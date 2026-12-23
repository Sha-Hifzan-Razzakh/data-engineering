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

# The shared library and epic code, importable from DAGs as de_core, e1 and de_assist (the
# e1_analytics_daily recipes need only the base dependencies, not the assist extra), plus the
# files the task callables resolve next to the package (Path(__file__).parents[2] and find_repo_root):
# pipeline configs in specs/, gold and fx SQL in sql/, and the Alembic migrations so
# `engine db upgrade` works from a container. The editable install keeps de_core and e1 under
# /opt/repo, so those lookups land on these copies and not on site-packages. The DLD landing
# folder is mounted at /opt/repo/data/landing/dld by docker-compose.airflow.yml.
USER root
RUN install -d -o airflow -g root /opt/repo
USER airflow
WORKDIR /opt/repo
COPY --chown=airflow:root pyproject.toml alembic.ini ./
COPY --chown=airflow:root de_core ./de_core
COPY --chown=airflow:root e1 ./e1
COPY --chown=airflow:root de_assist ./de_assist
COPY --chown=airflow:root specs ./specs
COPY --chown=airflow:root sql ./sql
COPY --chown=airflow:root migrations ./migrations
RUN pip install --no-cache-dir -e /opt/repo
WORKDIR /opt/airflow
