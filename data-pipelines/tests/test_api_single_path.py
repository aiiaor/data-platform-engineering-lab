import pytest

from pipeline_lib.sources.api import select_records


def test_selects_top_level_records():
    assert select_records({"orders": [{"id": 1}]}, ["orders"]) == [{"id": 1}]


def test_selects_root_array_and_allows_empty():
    assert select_records([], []) == []


@pytest.mark.parametrize("payload,path", [
    ({"other": []}, ["orders"]),
    ({"orders": None}, ["orders"]),
    ({"orders": {}}, ["orders"]),
    ([], ["orders"]),
    ({"orders": []}, []),
])
def test_rejects_missing_or_non_array_results(payload, path):
    with pytest.raises(ValueError):
        select_records(payload, path)
