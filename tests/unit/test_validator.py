import pytest

from src.ingestion.validator import (
    ValidationError,
    normalize_station_status_payload,
    normalize_station_status_station,
    validate_gbfs_payload,
)


def test_valid_station_status():
    payload = {
        "last_updated": 1789812345,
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
    validate_gbfs_payload("station_status", payload)


def test_missing_data_raises():
    with pytest.raises(ValidationError, match="missing 'data'"):
        validate_gbfs_payload("station_status", {"last_updated": 1})


def test_missing_required_field_raises():
    payload = {
        "last_updated": 1,
        "data": {"stations": [{"station_id": "A01"}]},
    }
    with pytest.raises(ValidationError, match="missing fields"):
        validate_gbfs_payload("station_status", payload)


def test_unknown_feed_name_raises():
    payload = {"data": {"stations": []}}
    with pytest.raises(ValidationError, match="Unknown feed name"):
        validate_gbfs_payload("unknown_feed", payload)


def test_valid_station_information():
    payload = {
        "last_updated": 1789812345,
        "data": {
            "stations": [
                {
                    "station_id": "A01",
                    "name": "Central Park",
                    "lat": 40.785091,
                    "lon": -73.968285,
                    "capacity": 30,
                }
            ]
        },
    }
    validate_gbfs_payload("station_information", payload)


def test_normalize_station_status_v2_to_v3():
    station_v2 = {
        "station_id": "A01",
        "num_bikes_available": 8,
        "num_bikes_disabled": 2,
    }
    normalized = normalize_station_status_station(station_v2)
    assert normalized["num_vehicles_available"] == 8
    assert normalized["num_vehicles_disabled"] == 2

    payload_v2 = {
        "data": {"stations": [station_v2]}
    }
    normalized_payload = normalize_station_status_payload(payload_v2)
    assert normalized_payload["data"]["stations"][0]["num_vehicles_available"] == 8
