.PHONY: install lint format types test test-slow up down inspect-app inspect-demo inspect inspect-up \
	assist-install assist-index assist-up assist-demo

install:
	pip install -e ".[dev,api]"
	pre-commit install

lint:
	ruff check .
	ruff format --check .

format:
	ruff check --fix .
	ruff format .

types:
	mypy

test:
	pytest

test-slow:
	pytest --run-slow

up:
	docker compose up -d

down:
	docker compose down

# Pipeline Inspector (docs/inspector/SPEC.md). INSPECT_DSN: the database to read; default
# E1BANK_DSN from the environment, else the local database of .env.example.
INSPECT_DSN ?= $(or $(E1BANK_DSN),postgresql://e1bank:e1bank@localhost:5432/e1bank)
INSPECT_DEMO_DSN ?= postgresql://postgres@localhost:5432/e1_inspect_demo

inspect-app:
	cd inspector && npm ci && npm run build

inspect-demo:
	de-inspect demo --dsn $(INSPECT_DEMO_DSN) --create

inspect: inspect-app
	INSPECT_DSN=$(INSPECT_DSN) de-inspect serve --port 8090

inspect-up:
	docker compose -f docker-compose.yml -f docker-compose.inspector.yml up -d --build inspector

# Assist (docs/guide/assist-user-guide.md). assist-index uses the environment (ASSIST_PROFILE,
# QDRANT_URL, keys); in Docker index with `$(ASSIST_COMPOSE) exec inspector de-assist index`
# once assist-up is running. assist-demo runs offline (no keys, no server) on the Inspector demo database
# (make inspect-demo first), keeping its document index on disk in ASSIST_QDRANT_PATH.
ASSIST_COMPOSE = docker compose -f docker-compose.yml -f docker-compose.inspector.yml -f docker-compose.assist.yml
ASSIST_QDRANT_PATH ?= $(HOME)/.cache/de_assist/qdrant-offline
ASSIST_DEMO = ASSIST_PROFILE=offline INSPECT_DSN=$(INSPECT_DEMO_DSN) ASSIST_DSN=$(INSPECT_DEMO_DSN) \
	de-assist --qdrant-path $(ASSIST_QDRANT_PATH)

assist-install:
	pip install -e ".[dev,api,assist]"

assist-index:
	de-assist index

assist-up:
	$(ASSIST_COMPOSE) up -d --build qdrant inspector

assist-demo:
	$(ASSIST_DEMO) index
	$(ASSIST_DEMO) ask "How reliable was P1 in the last 7 days?"
	$(ASSIST_DEMO) queries run run_summary --param days=30
	$(ASSIST_DEMO) recipe run --scheduled
	$(ASSIST_DEMO) analyses list
