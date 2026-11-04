CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS core_snapshot;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS marts;

-- Audit / lineage
CREATE TABLE IF NOT EXISTS audit.ingestion_metadata (
    ingestion_id TEXT PRIMARY KEY,
    pipeline_run_id TEXT,
    provider_id TEXT NOT NULL,
    feed_name TEXT NOT NULL,
    source_url TEXT,
    requested_at TIMESTAMPTZ,
    received_at TIMESTAMPTZ,
    http_status INTEGER,
    source_last_updated TIMESTAMPTZ,
    object_key TEXT,
    quarantine_key TEXT,
    sha256 TEXT,
    payload_size_bytes BIGINT,
    row_count INTEGER,
    status TEXT NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);

-- Staging station information (landing raw feed)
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

-- Staging station status (landing raw feed)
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
