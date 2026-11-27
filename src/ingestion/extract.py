import json
import os
import uuid

import requests
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

import src.common.config  # noqa: F401
from src.common.logging import get_logger
from src.ingestion.metadata import (
    compute_sha256,
    parse_source_last_updated,
    utcnow,
    write_ingestion_metadata,
)
from src.ingestion.s3_writer import (
    build_quarantine_object_key,
    build_raw_object_key,
    write_bytes_to_s3,
)
from src.ingestion.validator import (
    ValidationError,
    normalize_station_status_payload,
    validate_gbfs_payload,
)

logger = get_logger(__name__)


def get_http_session(retries: int = 3, backoff_factor: float = 0.5) -> requests.Session:
    session = requests.Session()
    retry_strategy = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


def _quarantine_and_record(base_meta, bucket, provider_id, feed_name,
                           requested_at, payload_bytes, status, error):
    quarantine_key = build_quarantine_object_key(
        provider_id, feed_name, requested_at.strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    logger.error(
        "pipeline=urban_mobility_ingestion provider=%s feed=%s status=%s error=%s quarantine_key=%s",
        provider_id,
        feed_name,
        status,
        error,
        quarantine_key,
    )
    write_bytes_to_s3(bucket, quarantine_key, payload_bytes)
    write_ingestion_metadata({
        **base_meta,
        "source_last_updated": None,
        "object_key": None,
        "quarantine_key": quarantine_key,
        "sha256": compute_sha256(payload_bytes),
        "payload_size_bytes": len(payload_bytes),
        "row_count": 0,
        "status": status,
        "error_message": error,
    })


def run_extraction(feed_name: str, provider_id: str, source_url: str,
                   pipeline_run_id: str) -> dict:
    ingestion_id = str(uuid.uuid4())
    bucket = os.environ.get("S3_BUCKET", "urban-mobility-data")

    requested_at = utcnow()
    session = get_http_session()

    try:
        response = session.get(source_url, timeout=30)
    except requests.RequestException as exc:
        received_at = utcnow()
        base_meta = {
            "ingestion_id": ingestion_id,
            "pipeline_run_id": pipeline_run_id,
            "provider_id": provider_id,
            "feed_name": feed_name,
            "source_url": source_url,
            "requested_at": requested_at,
            "received_at": received_at,
            "http_status": None,
        }
        _quarantine_and_record(
            base_meta, bucket, provider_id, feed_name, requested_at,
            str(exc).encode("utf-8"), "FAILED_NETWORK_ERROR", str(exc),
        )
        raise

    received_at = utcnow()

    base_meta = {
        "ingestion_id": ingestion_id,
        "pipeline_run_id": pipeline_run_id,
        "provider_id": provider_id,
        "feed_name": feed_name,
        "source_url": source_url,
        "requested_at": requested_at,
        "received_at": received_at,
        "http_status": response.status_code,
    }

    if response.status_code != 200:
        _quarantine_and_record(
            base_meta, bucket, provider_id, feed_name, requested_at,
            response.content, "FAILED_HTTP_ERROR",
            f"HTTP status {response.status_code}",
        )
        raise RuntimeError(f"HTTP error {response.status_code} for {feed_name}")

    payload_bytes = response.content

    try:
        payload = json.loads(payload_bytes)
    except json.JSONDecodeError as exc:
        _quarantine_and_record(
            base_meta, bucket, provider_id, feed_name, requested_at,
            payload_bytes, "FAILED_INVALID_JSON", str(exc),
        )
        raise

    # --- ADAPTER NORMALISASI GBFS v2 -> v3 ---
    if feed_name == "station_status":
        payload = normalize_station_status_payload(payload)
    # -----------------------------------------

    try:
        validate_gbfs_payload(feed_name, payload)
        source_last_updated = parse_source_last_updated(payload)
    except (ValidationError, ValueError) as exc:
        _quarantine_and_record(
            base_meta, bucket, provider_id, feed_name, requested_at,
            payload_bytes, "FAILED_VALIDATION", str(exc),
        )
        raise

    raw_key = build_raw_object_key(
        provider_id, feed_name,
        source_last_updated.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )
    write_bytes_to_s3(bucket, raw_key, payload_bytes)

    row_count = len(payload["data"]["stations"])
    write_ingestion_metadata({
        **base_meta,
        "source_last_updated": source_last_updated,
        "object_key": raw_key,
        "quarantine_key": None,
        "sha256": compute_sha256(payload_bytes),
        "payload_size_bytes": len(payload_bytes),
        "row_count": row_count,
        "status": "SUCCESS",
        "error_message": None,
    })

    logger.info(
        "pipeline=urban_mobility_ingestion provider=%s feed=%s run_id=%s "
        "status=success rows=%s s3_key=%s",
        provider_id, feed_name, pipeline_run_id, row_count, raw_key,
    )
    return {
        "object_key": raw_key,
        "ingestion_id": ingestion_id,
    }
