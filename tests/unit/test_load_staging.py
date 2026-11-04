from src.ingestion.load_staging import _to_bool


def test_to_bool_conversions():
    assert _to_bool(True) is True
    assert _to_bool(False) is False
    assert _to_bool(1) is True
    assert _to_bool(0) is False
    assert _to_bool("1") is True
    assert _to_bool("0") is False
    assert _to_bool(None) is None
    assert _to_bool("invalid") is None

