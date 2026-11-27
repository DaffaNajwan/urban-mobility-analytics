from unittest import mock

from src.ingestion import s3_writer
from src.ingestion.s3_writer import (
    build_quarantine_object_key,
    build_raw_object_key,
    get_s3_client,
)


def test_build_raw_object_key():
    key = build_raw_object_key("citibike", "station_status", "2026-09-22T10:00:00Z")
    expected = "raw/gbfs/provider=citibike/feed=station_status/source_last_updated=2026-09-22T10:00:00Z/payload.json"
    assert key == expected


def test_build_quarantine_object_key():
    key = build_quarantine_object_key("citibike", "station_status", "2026-09-22T10:00:00Z")
    expected = "quarantine/gbfs/provider=citibike/feed=station_status/requested_at=2026-09-22T10:00:00Z/payload.json"
    assert key == expected


def test_get_s3_client_is_cached():
    get_s3_client.cache_clear()
    try:
        with mock.patch.object(
            s3_writer.boto3, "client", side_effect=lambda *a, **k: object()
        ) as client_factory:
            first = get_s3_client()
            second = get_s3_client()
    finally:
        get_s3_client.cache_clear()

    assert client_factory.call_count == 1
    assert first is second

