import pytest
import yaml

from pipeline_lib.config import load_pipeline_config


@pytest.fixture
def config():
    return {
        "pipeline": {"name": "orders_pipeline", "schedule": None},
        "source": {"type": "api", "connection_id": "another_api", "endpoint": "/orders", "records_path": ["orders"]},
        "destination": {"type": "postgres", "connection_id": "another_db", "table": "raw_orders", "write_mode": "upsert", "columns": [{"name": "order_id", "source_field": "id"}, {"name": "amount", "source_field": "amount"}], "unique_key": ["order_id"]},
        "transformation": {"enabled": True, "dag_id": "daily_order_summary_dbt",},
    }


def write_config(tmp_path, config):
    path = tmp_path / "pipeline.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return path


def test_accepts_supported_types_and_other_connection_ids(tmp_path, config):
    assert load_pipeline_config(write_config(tmp_path, config)) == config


@pytest.mark.parametrize("dag_id", ["", "bad dag", "a" * 251, None, "orders_pipeline"])
def test_rejects_invalid_or_self_triggering_dag(tmp_path, config, dag_id):
    config["transformation"]["dag_id"] = dag_id
    with pytest.raises(ValueError, match="transformation.dag_id"):
        load_pipeline_config(write_config(tmp_path, config))


def test_rejects_legacy_model_configuration(tmp_path, config):
    config["transformation"] = {"enabled": True, "model": "restaurant_totals"}
    with pytest.raises(ValueError, match="unsupported fields"):
        load_pipeline_config(write_config(tmp_path, config))


@pytest.mark.parametrize("section,key,value", [
    ("source", "type", "csv"),
    ("source", "connection_id", ""),
    ("source", "endpoint", "https://example.com/orders"),
    ("destination", "type", "warehouse"),
    ("destination", "table", "bad;table"),
    ("destination", "columns", []),
    ("destination", "unique_key", ["unknown"]),
    ("destination", "write_mode", "replace"),
    ("transformation", "enebled", "True"),
])
def test_rejects_unsupported_or_invalid_settings(tmp_path, config, section, key, value):
    config[section][key] = value
    with pytest.raises(ValueError):
        load_pipeline_config(write_config(tmp_path, config))


@pytest.mark.parametrize("path", [None, "orders", ["data", "orders"], [""], [4]])
def test_rejects_invalid_records_path(tmp_path, config, path):
    config["source"]["records_path"] = path
    with pytest.raises(ValueError, match="records_path"):
        load_pipeline_config(write_config(tmp_path, config))


def test_accepts_root_records_path(tmp_path, config):
    config["source"]["records_path"] = []
    assert load_pipeline_config(write_config(tmp_path, config))["source"]["records_path"] == []


def test_accepts_append_without_unique_key(tmp_path, config):
    config["destination"]["write_mode"] = "append"
    del config["destination"]["unique_key"]
    assert load_pipeline_config(write_config(tmp_path, config))["destination"]["write_mode"] == "append"



def test_rejects_obsolete_data_type_fields(tmp_path, config):
    config["destination"]["columns"][0]["data_type"] = "integer"
    with pytest.raises(ValueError, match="Unknown column fields"):
        load_pipeline_config(write_config(tmp_path, config))
