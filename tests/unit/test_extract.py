import json
from contextlib import contextmanager
from unittest import mock

import pytest
import requests

from src.ingestion import extract
from src.ingestion.validator import ValidationError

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


class FakeResponse:
    def __init__(self, status_code=200, content=b""):
        self.status_code = status_code
        self.content = content


class FakeSession:
    def __init__(self, response=None, exc=None):
        self._response = response
        self._exc = exc

    def get(self, *args, **kwargs):
        if self._exc is not None:
            raise self._exc
        return self._response


@contextmanager
def _patched(response=None, exc=None):
    """Isolate run_extraction from HTTP, S3, and the warehouse."""
    with mock.patch.object(
        extract, "get_http_session", return_value=FakeSession(response, exc)
    ), mock.patch.object(extract, "write_bytes_to_s3") as write_s3, mock.patch.object(
        extract, "write_ingestion_metadata"
    ) as write_meta:
        yield write_s3, write_meta


def test_success_writes_raw_object_and_audit():
    response = FakeResponse(200, json.dumps(STATUS_PAYLOAD).encode())

    with _patched(response=response) as (write_s3, write_meta):
        result = extract.run_extraction(
            "station_status", "citibike", "http://example.test/status", "run-1"
        )

    assert result["object_key"].startswith(
        "raw/gbfs/provider=citibike/feed=station_status/"
    )
    write_s3.assert_called_once()
    audit = write_meta.call_args.args[0]
    assert audit["status"] == "SUCCESS"
    assert audit["row_count"] == 1
    assert audit["quarantine_key"] is None


def test_http_error_quarantines_and_raises():
    with _patched(
        response=FakeResponse(503, b"unavailable")
    ) as (write_s3, write_meta), pytest.raises(RuntimeError, match="HTTP error 503"):
        extract.run_extraction("station_status", "citibike", "http://x", "run-1")

    assert write_s3.call_args.args[1].startswith(
        "quarantine/gbfs/provider=citibike/feed=station_status/"
    )
    assert write_meta.call_args.args[0]["status"] == "FAILED_HTTP_ERROR"


def test_invalid_json_quarantines_and_raises():
    with _patched(
        response=FakeResponse(200, b"{not-json")
    ) as (write_s3, write_meta), pytest.raises(json.JSONDecodeError):
        extract.run_extraction("station_status", "citibike", "http://x", "run-1")

    assert write_meta.call_args.args[0]["status"] == "FAILED_INVALID_JSON"
    write_s3.assert_called_once()


def test_schema_mismatch_quarantines_and_raises():
    bad = {"last_updated": 1700000000, "data": {"stations": [{"station_id": "A01"}]}}
    with _patched(
        response=FakeResponse(200, json.dumps(bad).encode())
    ) as (_, write_meta), pytest.raises(ValidationError):
        extract.run_extraction("station_status", "citibike", "http://x", "run-1")

    assert write_meta.call_args.args[0]["status"] == "FAILED_VALIDATION"


def test_network_error_quarantines_and_raises():
    with _patched(exc=requests.Timeout("boom")) as (
        _,
        write_meta,
    ), pytest.raises(requests.Timeout):
        extract.run_extraction("station_status", "citibike", "http://x", "run-1")

    assert write_meta.call_args.args[0]["status"] == "FAILED_NETWORK_ERROR"


def test_v2_station_status_is_normalized_before_validation():
    v2 = {
        "last_updated": 1700000000,
        "data": {
            "stations": [
                {
                    "station_id": "A01",
                    "num_bikes_available": 8,
                    "num_bikes_disabled": 1,
                    "num_docks_available": 5,
                    "is_installed": True,
                    "is_renting": True,
                    "is_returning": True,
                }
            ]
        },
    }
    with _patched(response=FakeResponse(200, json.dumps(v2).encode())) as (_, write_meta):
        extract.run_extraction("station_status", "citibike", "http://x", "run-1")

    assert write_meta.call_args.args[0]["status"] == "SUCCESS"
