from datetime import datetime, timezone

import pytest

from src.ingestion.metadata import (
    build_snapshot_key,
    compute_sha256,
    parse_source_last_updated,
)


def test_compute_sha256():
    data = b"urban-mobility"
    result = compute_sha256(data)
    assert len(result) == 64
    assert result == "01be18f3fc34f161406dd73e04531a6f4ef13cd0da74625c1d08d2115c167899"


def test_parse_source_last_updated_int():
    payload = {"last_updated": 1700000000}
    dt = parse_source_last_updated(payload)
    assert dt.tzinfo == timezone.utc
    assert dt.timestamp() == 1700000000


def test_parse_source_last_updated_iso():
    payload = {"last_updated": "2026-09-22T10:00:00Z"}
    dt = parse_source_last_updated(payload)
    assert dt == datetime(2026, 9, 22, 10, 0, 0, tzinfo=timezone.utc)


def test_parse_source_last_updated_invalid():
    with pytest.raises(ValueError, match="Unsupported last_updated format"):
        parse_source_last_updated({"last_updated": None})


def test_build_snapshot_key():
    observed = datetime(2026, 9, 22, 10, 0, 0, tzinfo=timezone.utc)
    key1 = build_snapshot_key("citibike", "station_status", "101", observed)
    key2 = build_snapshot_key("citibike", "station_status", "101", observed)
    key3 = build_snapshot_key("citibike", "station_status", "102", observed)
    assert key1 == key2
    assert key1 != key3
    assert len(key1) == 32
