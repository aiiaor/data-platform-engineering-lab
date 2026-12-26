import pytest

from pipeline_lib.destinations.postgres import format_records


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
