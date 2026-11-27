"""Integration test untuk lapisan staging (butuh PostgreSQL yang hidup).

Dilewati secara default. Aktifkan dengan:

    docker compose up -d postgres-warehouse
    set RUN_INTEGRATION_TESTS=1
    pytest tests/integration -v

Skema staging dibuat oleh sql/init_warehouse.sql saat container warehouse
pertama kali start.
"""
import copy
import json
import os
from pathlib import Path

import psycopg2
import pytest

from src.ingestion.load_staging import _load
from src.ingestion.metadata import get_warehouse_connection

pytestmark = pytest.mark.integration

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "station_status_payload.json"
PROVIDER_ID = "integration_provider"


def _require_enabled():
    if os.environ.get("RUN_INTEGRATION_TESTS") != "1":
        pytest.skip("set RUN_INTEGRATION_TESTS=1 untuk menjalankan tes integrasi DB")


@pytest.fixture()
def connection():
    _require_enabled()
    try:
        conn = get_warehouse_connection()
    except psycopg2.OperationalError as exc:
        pytest.skip(f"warehouse tidak dapat dijangkau: {exc}")
    _cleanup(conn)
    yield conn
    _cleanup(conn)
    conn.close()


def _cleanup(conn):
    with conn, conn.cursor() as cur:
        cur.execute(
            "delete from staging.src_station_status where provider_id = %s",
            (PROVIDER_ID,),
        )


def _payload():
    return json.loads(FIXTURE.read_text())


def test_load_is_idempotent_and_refreshes_flags(connection):
    payload = _payload()

    assert _load(PROVIDER_ID, "fixture/key.json", "it-run-1", payload, "station_status") == 1

    # Snapshot yang sama (observed_at identik) harus upsert, bukan duplikat.
    updated = copy.deepcopy(payload)
    station = updated["data"]["stations"][0]
    station["num_vehicles_available"] = 2
    station["is_installed"] = False

    assert _load(PROVIDER_ID, "fixture/key.json", "it-run-2", updated, "station_status") == 1

    with connection.cursor() as cur:
        cur.execute(
            """
            select num_vehicles_available, is_installed, ingestion_id
            from staging.src_station_status
            where provider_id = %s and station_id = %s
            """,
            (PROVIDER_ID, station["station_id"]),
        )
        rows = cur.fetchall()

    assert len(rows) == 1
    num_vehicles, is_installed, ingestion_id = rows[0]
    assert num_vehicles == 2
    assert is_installed is False
    assert ingestion_id == "it-run-2"
