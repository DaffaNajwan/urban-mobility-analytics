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

# Muat data contoh ke schema `seed` (aman: tidak menyentuh landing produksi).
# Untuk menjalankan model terhadap data contoh: DBT_LANDING_SOURCE=warehouse_seed
dbt-seed:
	cd dbt && dbt seed --profiles-dir .