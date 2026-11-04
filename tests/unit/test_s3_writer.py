from src.ingestion.s3_writer import (
    build_quarantine_object_key,
    build_raw_object_key,
)


def test_build_raw_object_key():
    key = build_raw_object_key("citibike", "station_status", "2026-09-22T10:00:00Z")
    expected = "raw/gbfs/provider=citibike/feed=station_status/source_last_updated=2026-09-22T10:00:00Z/payload.json"
    assert key == expected


def test_build_quarantine_object_key():
    key = build_quarantine_object_key("citibike", "station_status", "2026-09-22T10:00:00Z")
    expected = "quarantine/gbfs/provider=citibike/feed=station_status/requested_at=2026-09-22T10:00:00Z/payload.json"
    assert key == expected

