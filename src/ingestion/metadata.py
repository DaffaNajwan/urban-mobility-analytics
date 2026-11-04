import hashlib
import os
from datetime import datetime, timezone

import psycopg2


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def compute_sha256(payload_bytes: bytes) -> str:
    return hashlib.sha256(payload_bytes).hexdigest()


def parse_source_last_updated(payload: dict) -> datetime:
    last_updated = payload.get("last_updated")
    if isinstance(last_updated, int):
        return datetime.fromtimestamp(last_updated, tz=timezone.utc)
    if isinstance(last_updated, str):
        return datetime.fromisoformat(last_updated.replace("Z", "+00:00"))
    raise ValueError("Unsupported last_updated format")


def build_snapshot_key(
    provider_id: str,
    feed_name: str,
    station_id: str,
    observed_at: datetime,
) -> str:
    raw_key = f"{provider_id}|{feed_name}|{station_id}|{observed_at.isoformat()}"
    return hashlib.md5(raw_key.encode("utf-8")).hexdigest()


def get_warehouse_connection():
    return psycopg2.connect(
        host=os.environ.get("WAREHOUSE_HOST", "localhost"),
        port=int(os.environ.get("WAREHOUSE_PORT", "5432")),
        dbname=os.environ.get("WAREHOUSE_DB", "warehouse"),
        user=os.environ.get("WAREHOUSE_USER", "warehouse"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "warehouse"),
    )


def write_ingestion_metadata(metadata: dict) -> None:
    conn = get_warehouse_connection()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.ingestion_metadata (
                    ingestion_id, pipeline_run_id, provider_id, feed_name,
                    source_url, requested_at, received_at, http_status,
                    source_last_updated, object_key, quarantine_key,
                    sha256, payload_size_bytes, row_count, status, error_message
                ) VALUES (
                    %(ingestion_id)s, %(pipeline_run_id)s, %(provider_id)s,
                    %(feed_name)s, %(source_url)s, %(requested_at)s,
                    %(received_at)s, %(http_status)s, %(source_last_updated)s,
                    %(object_key)s, %(quarantine_key)s, %(sha256)s,
                    %(payload_size_bytes)s, %(row_count)s, %(status)s,
                    %(error_message)s
                )
                ON CONFLICT (ingestion_id) DO UPDATE SET
                    status = EXCLUDED.status,
                    error_message = EXCLUDED.error_message,
                    object_key = EXCLUDED.object_key,
                    quarantine_key = EXCLUDED.quarantine_key
                """,
                metadata,
            )
    finally:
        conn.close()
