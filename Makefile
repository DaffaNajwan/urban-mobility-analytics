.PHONY: up down logs lint test dbt-run dbt-test

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f airflow-scheduler

lint:
	ruff check src tests dags

test:
	python -m pytest tests/unit -v

dbt-run:
	cd dbt && dbt run --profiles-dir .

dbt-test:
	cd dbt && dbt test --profiles-dir .