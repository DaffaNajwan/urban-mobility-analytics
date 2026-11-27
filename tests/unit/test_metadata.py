from datetime import datetime, timezone
from unittest import mock

import pytest

from src.ingestion import metadata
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


class _FakeCursor:
    def __init__(self):
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))


class _FakeConnection:
    def __init__(self):
        self._cursor = _FakeCursor()
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


def _empty_metadata():
    return {
        key: None
        for key in [
            "ingestion_id",
            "pipeline_run_id",
            "provider_id",
            "feed_name",
            "source_url",
            "requested_at",
            "received_at",
            "http_status",
            "source_last_updated",
            "object_key",
            "quarantine_key",
            "sha256",
            "payload_size_bytes",
            "row_count",
            "status",
            "error_message",
        ]
    }


def test_write_ingestion_metadata_executes_upsert_and_closes():
    connection = _FakeConnection()
    with mock.patch.object(
        metadata, "get_warehouse_connection", return_value=connection
    ):
        metadata.write_ingestion_metadata(_empty_metadata())

    sql, params = connection._cursor.executed[0]
    assert "INSERT INTO audit.ingestion_metadata" in sql
    assert "ON CONFLICT (ingestion_id)" in sql
    assert params is not None
    assert connection.closed is True
