-- One-time fix: separate the landing tables (src_*) from the dbt staging views (stg_*)
DROP VIEW IF EXISTS staging.stg_station_status;
DROP VIEW IF EXISTS staging.stg_station_information;

DO $$
BEGIN
    IF to_regclass('staging.stg_station_status__dbt_backup') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE staging.stg_station_status__dbt_backup RENAME TO src_station_status';
    ELSIF to_regclass('staging.stg_station_status') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE staging.stg_station_status RENAME TO src_station_status';
    END IF;

    IF to_regclass('staging.stg_station_information__dbt_backup') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE staging.stg_station_information__dbt_backup RENAME TO src_station_information';
    ELSIF to_regclass('staging.stg_station_information') IS NOT NULL THEN
        EXECUTE 'ALTER TABLE staging.stg_station_information RENAME TO src_station_information';
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS staging.src_station_information (
    provider_id TEXT NOT NULL,
    station_id TEXT NOT NULL,
    station_name TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    capacity INTEGER,
    source_last_updated TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    object_key TEXT,
    ingestion_id TEXT,
    CONSTRAINT uq_src_station_info UNIQUE (provider_id, station_id, source_last_updated)
);

CREATE TABLE IF NOT EXISTS staging.src_station_status (
    snapshot_key TEXT PRIMARY KEY,
    provider_id TEXT NOT NULL,
    station_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    num_vehicles_available INTEGER,
    num_docks_available INTEGER,
    is_installed BOOLEAN,
    is_renting BOOLEAN,
    is_returning BOOLEAN,
    source_last_updated TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL,
    object_key TEXT,
    ingestion_id TEXT,
    CONSTRAINT uq_src_station_status UNIQUE (provider_id, station_id, observed_at),
    CONSTRAINT chk_src_vehicles_nonneg CHECK (num_vehicles_available IS NULL OR num_vehicles_available >= 0),
    CONSTRAINT chk_src_docks_nonneg CHECK (num_docks_available IS NULL OR num_docks_available >= 0)
);

CREATE INDEX IF NOT EXISTS idx_src_status_observed
    ON staging.src_station_status (observed_at);