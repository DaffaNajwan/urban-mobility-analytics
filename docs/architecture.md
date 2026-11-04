# Architecture

GBFS API -> Python ingestion (fetch, validate, hash, metadata) -> MinIO/S3 raw immutable
-> PostgreSQL staging (idempotent upsert) -> dbt (snapshot SCD2, core dims+fact, marts)
-> Metabase (BI).

Airflow adalah orchestration/control plane: scheduling, dependency, retry, failure handling.
Airflow bukan storage dan bukan tempat business logic.

Roles:
- Python: extract + initial validation + metadata + raw storage
- MinIO/S3: durable raw landing zone dan sumber reprocessing
- PostgreSQL: analytical warehouse skala portfolio (staging/core/marts) + audit
- dbt: transformation, testing, documentation, lineage
- Metabase: consumption dari marts saja
- Docker: reproducibility environment
- GitHub Actions: CI (lint, unit test, dbt seed/run/test)