.PHONY: install lint format types test test-slow up down inspect-app inspect-demo inspect inspect-up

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
