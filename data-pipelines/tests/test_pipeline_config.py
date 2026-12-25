import pytest
import yaml

from pipeline_lib.config import load_pipeline_config


@pytest.fixture
def config():
    return {
        "pipeline": {"name": "orders_pipeline", "schedule": None},
        "source": {"type": "api", "connection_id": "another_api", "endpoint": "/orders"},
        "destination": {"type": "postgres", "connection_id": "another_db", "table": "raw_orders"},
        "transformation": {"enabled": True, "model": "restaurant_totals",},
    }


def write_config(tmp_path, config):
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return path


def test_accepts_supported_types_and_other_connection_ids(tmp_path, config):
    assert load_pipeline_config(write_config(tmp_path, config)) == config


@pytest.mark.parametrize("section,key,value", [
    ("source", "type", "csv"),
    ("source", "connection_id", ""),
    ("source", "endpoint", "https://example.com/orders"),
    ("destination", "type", "warehouse"),
    ("destination", "table", "another_table"),
    ("transformation", "enebled", "True"),
])
def test_rejects_unsupported_or_invalid_settings(tmp_path, config, section, key, value):
    config[section][key] = value
    with pytest.raises(ValueError):
        load_pipeline_config(write_config(tmp_path, config))
