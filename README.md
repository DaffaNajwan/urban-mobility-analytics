# Urban Mobility Analytics

Production-style ELT pipeline for urban mobility analytics: captures GBFS station
snapshots into immutable object storage, orchestrates ingestion with Airflow,
models a PostgreSQL warehouse with dbt, and serves analytics-ready data marts for BI.

## 1. Problem
Public shared-mobility APIs provide near-real-time operational state but are not
primarily designed as historical analytical stores. This project captures periodic
GBFS station-status snapshots, preserves raw source data in object storage, loads
historical observations into a PostgreSQL analytical warehouse, and builds
analytics-ready data marts using dbt.

## 2. Business Questions
1. Which stations experience frequent bike shortages?
2. Which stations frequently reach capacity?
3. What hours have the highest shortage rates?
4. How does availability differ between weekdays and weekends?
5. Which stations require the most operational attention?

## 3. Data Source
- Source type: Public GBFS feed
- Standard: GBFS v3.x
- Feeds: station_information, station_status
- Refresh strategy: every 5 minutes (subject to provider TTL and rate limits)
- Historical data: not provided by source; generated through periodic snapshots
- Known limitation: historical completeness depends on pipeline uptime

## 4. Architecture
GBFS API -> Python ingestion -> MinIO/S3 raw immutable -> PostgreSQL staging
-> dbt core (dims + fact) -> dbt marts -> Metabase.
Airflow is the orchestration/control plane above all components.

## 5. Technology Stack
Python, MinIO (S3-compatible), Apache Airflow, PostgreSQL, dbt, Docker, GitHub Actions, Metabase.

## 6. Data Flow
extract -> validate -> quarantine-or-raw -> audit metadata -> load staging
-> dbt snapshot -> dbt run -> dbt test -> marts -> BI.

## 7. Storage Design
Raw payloads immutable and partitioned:
raw/gbfs/provider=.../feed=.../source_last_updated=.../payload.json
Invalid payloads go to quarantine/ with reason metadata.

## 8. Warehouse Design
staging (source-shaped) -> core (dim_station SCD2, dim_date, fact_station_status)
-> marts (hourly, daily).

## 9. Data Model
- Grain of fact_station_status: one station status observation per source update.
- Unique business key: provider_id + station_id + observed_at.
- snapshot_key = hash(provider|feed|station_id|observed_at).

## 10. Incremental Strategy
Fact and marts are incremental with `unique_key` and configurable lookback
windows for late-arriving data, overridable via `dbt run --vars`:

| Model | Var | Default |
|---|---|---|
| fact_station_status | `fact_lookback_hours` | 1 |
| mart_station_hourly | `mart_hourly_lookback_hours` | 3 |
| mart_station_daily | `mart_daily_lookback_days` | 2 |

Full refresh required after major logic change, grain change, or historical correction.

## 11. Data Quality
Three layers: ingestion validation (HTTP/JSON/schema), database constraints
(NOT NULL, CHECK, UNIQUE), dbt tests (unique, not_null, custom business tests).
vehicles > capacity is a warning (documented policy, not a source guarantee).

## 12. Error Handling
| Failure | Response |
|---|---|
| API 429/5xx/timeout | retry with backoff |
| invalid JSON / schema mismatch | quarantine + fail, no downstream publish |
| S3/DB load failure | task failure, idempotent retry safe |
| dbt test failure | stop downstream |
| pipeline downtime | gap recorded; not recoverable from GBFS current-state API |

## 13. Logging & Observability
Structured application logs plus audit.ingestion_metadata
(run id, http status, row count, sha256, object key, status, error).

## 14. CI/CD
GitHub Actions runs lint, unit tests, docker compose validation, dbt seed,
snapshot, run, test. Failing dbt test fails the pull request.
CI reads sample data from dbt seeds (schema `seed`) via `DBT_LANDING_SOURCE=warehouse_seed`;
production/Airflow uses the default live landing source (`warehouse`). `dbt seed`
never writes to the production landing schema.

## 15. Docker Setup
git clone -> docker compose up --build -d
Airflow: localhost:8080 (admin/admin)
MinIO console: localhost:9001 (minioadmin/minioadmin)
Metabase: localhost:3000

## 16. Performance
No performance numbers are claimed without measurement. Benchmarks (full refresh
vs incremental, query runtime) will be reported from actual execution only.

## 17. Cost
Local run incurs no cloud infrastructure bill. Cloud cost would depend on object
storage volume, requests, transfer, retrieval, region, and storage class.
No monthly figure is claimed without AWS Pricing Calculator estimation.

## 18. Reproducibility
Everything runs from docker compose; CI uses synthetic seeds, not live API calls.

## 19. Limitations
- GBFS is current-state; missed snapshots cannot be recovered.
- PostgreSQL is a portfolio-scale warehouse, not an enterprise cloud warehouse.
- Thresholds (lookback windows, warning severity) are engineering assumptions, configurable.

## 20. Future Improvements
Partitioning if volume justifies it, S3 lifecycle policies, freshness alerting,
multi-provider support, operational dashboard from audit table.

## License
MIT License. See LICENSE.