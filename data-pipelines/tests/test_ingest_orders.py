import pytest

from pipeline_lib.destinations.postgres import format_records, write_postgres


CONFIG = {"columns": [
    {"name": "customer_id", "source_field": "id"},
    {"name": "customer_name", "source_field": "name"},
    {"name": "amount", "source_field": "amount"},
]}


def test_maps_values_without_rounding():
    assert format_records([{"name": "A", "id": 5, "amount": 12.345}], CONFIG) == [(5, "A", 12.345)]


def test_preserves_null_values():
    assert format_records([{"name": None, "id": 5, "amount": None}], CONFIG) == [(5, None, None)]


def test_rejects_missing_field():
    with pytest.raises(ValueError, match="missing source field"):
        format_records([{"id": 5}], CONFIG)


def test_accepts_empty_list():
    assert format_records([], CONFIG) == []


UPSERT_CONFIG = {
    "columns": [{"name": "id", "source_field": "id"}, {"name": "value", "source_field": "value"}],
    "write_mode": "upsert",
    "unique_key": ["id"],
}


def test_upsert_rejects_duplicate_keys_before_database_access():
    with pytest.raises(ValueError, match="Duplicate unique key.*positions 0 and 101"):
        write_postgres([(1, "first")] + [(i, "value") for i in range(2, 102)] + [(1, "last")], UPSERT_CONFIG)


def test_upsert_rejects_non_scalar_unique_keys():
    with pytest.raises(ValueError, match="must be scalar"):
        write_postgres([([1], "value")], UPSERT_CONFIG)


def test_upsert_checks_all_columns_of_composite_key():
    from pipeline_lib.destinations.postgres import _reject_duplicate_unique_keys

    config = {**UPSERT_CONFIG, "unique_key": ["id", "value"]}
    _reject_duplicate_unique_keys([(1, "A"), (1, "B")], config)
    with pytest.raises(ValueError, match="Duplicate unique key"):
        _reject_duplicate_unique_keys([(1, "A"), (1, "A")], config)
