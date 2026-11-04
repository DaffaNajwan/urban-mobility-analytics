from typing import Any

REQUIRED_STATION_STATUS_FIELDS = {
    "station_id",
    "num_vehicles_available",
    "num_docks_available",
    "is_installed",
    "is_renting",
    "is_returning",
}

REQUIRED_STATION_INFORMATION_FIELDS = {
    "station_id",
    "name",
    "lat",
    "lon",
    "capacity",
}


class ValidationError(Exception):
    pass


def normalize_station_status_station(station: dict) -> dict:
    """Adapter versi GBFS: petakan nama field v1/v2 (num_bikes_*)
    ke nama kanonik v3 (num_vehicles_*)."""
    out = dict(station)
    if "num_vehicles_available" not in out and "num_bikes_available" in out:
        out["num_vehicles_available"] = out["num_bikes_available"]
    if "num_vehicles_disabled" not in out and "num_bikes_disabled" in out:
        out["num_vehicles_disabled"] = out["num_bikes_disabled"]
    return out


def normalize_station_status_payload(payload: dict) -> dict:
    out = dict(payload)
    data = dict(out.get("data", {}))
    stations = data.get("stations", [])
    data["stations"] = [normalize_station_status_station(s) for s in stations]
    out["data"] = data
    return out


def validate_gbfs_payload(feed_name: str, payload: Any) -> None:
    if not isinstance(payload, dict):
        raise ValidationError("Payload is not a JSON object")
    if "data" not in payload:
        raise ValidationError("Payload missing 'data' field")
    data = payload["data"]
    if not isinstance(data, dict):
        raise ValidationError("Payload 'data' is not an object")
    if "stations" not in data:
        raise ValidationError("Payload missing 'data.stations' field")
    stations = data["stations"]
    if not isinstance(stations, list):
        raise ValidationError("'data.stations' is not a list")

    if feed_name == "station_status":
        required = REQUIRED_STATION_STATUS_FIELDS
    elif feed_name == "station_information":
        required = REQUIRED_STATION_INFORMATION_FIELDS
    else:
        raise ValidationError(f"Unknown feed name: {feed_name}")

    for index, station in enumerate(stations):
        if not isinstance(station, dict):
            raise ValidationError(f"Station index {index} is not an object")
        missing = required - set(station.keys())
        if missing:
            raise ValidationError(
                f"Station index {index} missing fields: {sorted(missing)}"
            )