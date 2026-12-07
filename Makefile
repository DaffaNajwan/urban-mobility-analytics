.PHONY: up down logs lint test dbt-run dbt-test dbt-seed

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

# Load sample data into the `seed` schema (safe: does not touch production landing).
# To run the models against sample data: DBT_LANDING_SOURCE=warehouse_seed
dbt-seed:
	cd dbt && dbt seed --profiles-dir .