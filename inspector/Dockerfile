# Pipeline Inspector image: the React app built with Node, served by the read-only FastAPI app.
# Build context is the repo root (see docker-compose.inspector.yml).

# 1. Build the app (inspector/dist).
FROM node:22-slim AS app
WORKDIR /src/inspector
COPY inspector/package.json inspector/package-lock.json ./
RUN npm ci
COPY inspector/ ./
# Repo the Assist pages link quoted documents into (`<url>/blob/<commit>/<path>`); empty: the
# upstream GitHub repo. docker compose build --build-arg VITE_REPO_URL=https://git.example/org/repo
ARG VITE_REPO_URL=
RUN npm run build

# 2. The API, the engine package it reads with, and the files it shows (pipeline YAMLs, DAG specs).
# EXTRAS=api,assist also installs Assist (/api/v1/assist and the de-assist command, mounted when
# ASSIST_ENABLED=true; docker-compose.assist.yml builds it so). de_assist, its config and the docs
# corpus it indexes are copied either way: they are small and unused without the extra.
FROM python:3.12-slim
ARG EXTRAS=api
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 INSPECT_REPO_ROOT=/opt/repo \
    ASSIST_CONFIG=/opt/repo/configs/assist.yaml
WORKDIR /opt/repo
COPY pyproject.toml README.md ./
COPY de_core ./de_core
COPY e1 ./e1
COPY de_assist ./de_assist
RUN pip install --no-cache-dir ".[${EXTRAS}]"
COPY specs ./specs
COPY airflow/config/dags ./airflow/config/dags
COPY configs/assist.yaml ./configs/assist.yaml
COPY docs ./docs
COPY contracts ./contracts
COPY --from=app /src/inspector/dist ./inspector/dist

RUN useradd --create-home --uid 10001 inspector
USER inspector
# Assist's embedding cache; docker-compose.assist.yml mounts a volume here, which takes this owner.
RUN mkdir -p /home/inspector/.cache/de_assist
EXPOSE 8090
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8090/health', timeout=4)"
CMD ["de-inspect", "serve", "--host", "0.0.0.0", "--port", "8090"]
