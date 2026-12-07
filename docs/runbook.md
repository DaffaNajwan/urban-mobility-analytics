# Runbook

## If a DAG fails
1. Open the Airflow UI -> DAG -> Graph/Log tab of the red task.
2. Check `audit.ingestion_metadata` for the status and error_message of the last run.
3. Check the `quarantine/` prefix in MinIO for the problematic payload.
4. Distinguish transient failures (retry helps) from data quality failures (fix source/schema).
5. Trigger again once the root cause is understood.

## If the source schema changes
1. Collect evidence from quarantine.
2. Update the validator and dbt models if the change is accepted.
3. Run `dbt run --full-refresh` if historical logic changes.

## If the pipeline is down
1. Record the missing interval.
2. Missed snapshots CANNOT be recovered from GBFS (the source is current-state).
3. Continue the pipeline; completeness is recorded in the audit table.

## Migration: SCD2 effective-dating fix
`dim_station` now uses `source_last_updated` (source time) as `valid_from`
/ `valid_to`, instead of the dbt execution time. On deployments that already
contain old snapshots, the `source_last_updated` column in
`core_snapshot.dim_station_snapshot` will be NULL for old versions. Do this once:

```
dbt snapshot --full-refresh   # snapshot is rebuilt from src_station_information
dbt run --full-refresh        # fact & marts are rebuilt from scratch
dbt test
```

After that, run normally (`dbt snapshot && dbt run && dbt test`).

## Seed vs landing data (important)
`dbt seed` writes to the **`seed`** schema (not `staging`), so it is safe to run
and **does not overwrite ingested data**. Staging & snapshot models select the
source via the `landing_source` var:

- `warehouse` (default) -> production landing `staging.src_station_*`
- `warehouse_seed` -> sample data `seed.src_station_*` (CI/local)

Override, e.g. to run the models against sample data:
`DBT_LANDING_SOURCE=warehouse_seed dbt run --profiles-dir .`
GitHub Actions uses `warehouse_seed`; Airflow/production uses the default `warehouse`.
