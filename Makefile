.PHONY: setup start stop test lint clean

setup:
	cp -n .env.example .env || true
	docker compose build
	docker compose up airflow-init

start:
	docker compose up -d

stop:
	docker compose down

test:
	docker compose run --rm airflow-api-server pytest

lint:
	docker compose run --rm airflow-api-server python -m compileall dags src tests

clean:
	docker compose down --volumes --remove-orphans

