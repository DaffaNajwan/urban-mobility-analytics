from contextlib import contextmanager
from unittest import mock

from src.ingestion import load_staging
from src.ingestion.load_staging import _to_bool

STATUS_PAYLOAD = {
    "last_updated": 1700000000,
    "data": {
        "stations": [
            {
                "station_id": "A01",
                "num_vehicles_available": 10,
                "num_docks_available": 5,
                "is_installed": True,
                "is_renting": True,
                "is_returning": True,
            }
        ]
    },
}

STATUS_PAYLOAD_V2 = {
    "last_updated": 1700000000,
    "data": {
        "stations": [
            {
                "station_id": "A01",
                "num_bikes_available": 8,
                "num_docks_available": 5,
                "is_installed": 1,
                "is_renting": 1,
                "is_returning": 1,
            }
        ]
    },
}

INFO_PAYLOAD = {
    "last_updated": 1700000000,
    "data": {
        "stations": [
            {
                "station_id": "A01",
                "name": "Central",
                "lat": 40.7,
                "lon": -73.9,
                "capacity": 30,
            }
        ]
    },
}


class FakeCursor:
    def __init__(self, rowcount=1):
        self.rowcount = rowcount
        self.executed = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))


class FakeConnection:
    def __init__(self, rowcount=1):
        self._cursor = FakeCursor(rowcount)
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


@contextmanager
def _patched_load(rowcount=1):
    connection = FakeConnection(rowcount)
    with mock.patch.object(
        load_staging, "get_warehouse_connection", return_value=connection
    ), mock.patch.object(load_staging, "execute_values") as execute_values:
        yield execute_values, connection


def test_to_bool_conversions():
    assert _to_bool(True) is True
    assert _to_bool(False) is False
    assert _to_bool(1) is True
    assert _to_bool(0) is False
    assert _to_bool("1") is True
    assert _to_bool("0") is False
    assert _to_bool(None) is None
    assert _to_bool("invalid") is None


def test_load_status_builds_one_row_per_station():
    with _patched_load() as (execute_values, connection):
        load_staging._load("citibike", "key", "ing-1", STATUS_PAYLOAD, "station_status")

    execute_values.assert_called_once()
    assert len(execute_values.call_args.args[2]) == 1
    assert connection.closed is True


def test_load_status_empty_stations_returns_zero_without_insert():
    empty = {"last_updated": 1700000000, "data": {"stations": []}}
    with _patched_load() as (execute_values, _connection):
        rows = load_staging._load("citibike", "key", "ing-1", empty, "station_status")

    assert rows == 0
    execute_values.assert_not_called()


def test_load_status_upsert_refreshes_all_flags():
    with _patched_load() as (execute_values, _connection):
        load_staging._load("citibike", "key", "ing-1", STATUS_PAYLOAD, "station_status")

    sql = execute_values.call_args.args[1]
    assert "is_installed = EXCLUDED.is_installed" in sql
    assert "is_renting = EXCLUDED.is_renting" in sql
    assert "is_returning = EXCLUDED.is_returning" in sql


def test_load_status_normalizes_v2_field_names():
    with _patched_load() as (execute_values, _connection):
        load_staging._load(
            "citibike", "key", "ing-1", STATUS_PAYLOAD_V2, "station_status"
        )

    row = execute_values.call_args.args[2][0]
    # column num_vehicles_available (index 4) is populated from num_bikes_available
    assert row[4] == 8


def test_load_information_builds_rows():
    with _patched_load() as (execute_values, _connection):
        load_staging._load(
            "citibike", "key", "ing-1", INFO_PAYLOAD, "station_information"
        )

    row = execute_values.call_args.args[2][0]
    assert row[1] == "A01"
    assert row[5] == 30

