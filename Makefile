.PHONY: install lint format types test test-slow up down

install:
	pip install -e ".[dev]"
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
