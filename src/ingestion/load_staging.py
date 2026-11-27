import json
import os

from psycopg2.extras import execute_values

import src.common.config  # noqa: F401
from src.common.logging import get_logger
from src.ingestion.metadata import (
    build_snapshot_key,
    get_warehouse_connection,
    parse_source_last_updated,
    utcnow,
)
from src.ingestion.s3_writer import read_bytes_from_s3
from src.ingestion.validator import normalize_station_status_station

logger = get_logger(__name__)


def _to_bool(value):
    """Adapter tipe GBFS: flag 0/1 (v1/v2) -> boolean (kanon v3)."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    try:
        return bool(int(value))
    except (TypeError, ValueError):
        return None


def _load(provider_id, object_key, ingestion_id, payload, feed_name):
    source_last_updated = parse_source_last_updated(payload)
    ingested_at = utcnow()
    stations = payload["data"]["stations"]
    if feed_name == "station_status":
        stations = [normalize_station_status_station(s) for s in stations]
    conn = get_warehouse_connection()
    try:
        with conn, conn.cursor() as cur:
            if feed_name == "station_status":
                rows = [
                    (
                        build_snapshot_key(provider_id, feed_name, str(st["station_id"]), source_last_updated),
                        provider_id,
                        str(st["station_id"]),
                        source_last_updated,
                        st.get("num_vehicles_available"),
                        st.get("num_docks_available"),
                        _to_bool(st.get("is_installed")),
                        _to_bool(st.get("is_renting")),
                        _to_bool(st.get("is_returning")),
                        source_last_updated,
                        ingested_at,
                        object_key,
                        ingestion_id,
                    )
                    for st in stations
                ]
                if not rows:
                    logger.warning("No station status rows found to load for provider=%s", provider_id)
                    return 0

                execute_values(
                    cur,
                    """
                    INSERT INTO staging.src_station_status (
                        snapshot_key, provider_id, station_id, observed_at,
                        num_vehicles_available, num_docks_available,
                        is_installed, is_renting, is_returning,
                        source_last_updated, ingested_at, object_key, ingestion_id
                    ) VALUES %s
                    ON CONFLICT (provider_id, station_id, observed_at)
                    DO UPDATE SET
                        num_vehicles_available = EXCLUDED.num_vehicles_available,
                        num_docks_available = EXCLUDED.num_docks_available,
                        is_installed = EXCLUDED.is_installed,
                        is_renting = EXCLUDED.is_renting,
                        is_returning = EXCLUDED.is_returning,
                        ingested_at = EXCLUDED.ingested_at,
                        object_key = EXCLUDED.object_key,
                        ingestion_id = EXCLUDED.ingestion_id
                    """,
                    rows,
                )
            else:
                rows = [
                    (
                        provider_id,
                        str(st["station_id"]),
                        st.get("name"),
                        st.get("lat"),
                        st.get("lon"),
                        st.get("capacity"),
                        source_last_updated,
                        ingested_at,
                        object_key,
                        ingestion_id,
                    )
                    for st in stations
                ]
                if not rows:
                    logger.warning("No station information rows found to load for provider=%s", provider_id)
                    return 0

                execute_values(
                    cur,
                    """
                    INSERT INTO staging.src_station_information (
                        provider_id, station_id, station_name, latitude,
                        longitude, capacity, source_last_updated, ingested_at,
                        object_key, ingestion_id
                    ) VALUES %s
                    ON CONFLICT (provider_id, station_id, source_last_updated)
                    DO UPDATE SET
                        station_name = EXCLUDED.station_name,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        capacity = EXCLUDED.capacity,
                        ingested_at = EXCLUDED.ingested_at,
                        object_key = EXCLUDED.object_key,
                        ingestion_id = EXCLUDED.ingestion_id
                    """,
                    rows,
                )
            row_count = cur.rowcount
            logger.info(
                "pipeline=urban_mobility_staging feed=%s provider=%s loaded_rows=%s object_key=%s",
                feed_name,
                provider_id,
                row_count,
                object_key,
            )
            return row_count
    finally:
        conn.close()


def load_station_status_to_staging(provider_id, object_key, ingestion_id):
    bucket = os.environ.get("S3_BUCKET", "urban-mobility-data")
    payload = json.loads(read_bytes_from_s3(bucket, object_key))
    return _load(provider_id, object_key, ingestion_id, payload, "station_status")


def load_station_information_to_staging(provider_id, object_key, ingestion_id):
    bucket = os.environ.get("S3_BUCKET", "urban-mobility-data")
    payload = json.loads(read_bytes_from_s3(bucket, object_key))
    return _load(provider_id, object_key, ingestion_id, payload, "station_information")
