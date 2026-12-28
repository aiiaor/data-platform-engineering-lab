import copy

import pytest
import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api.main import app
from pipeline_lib.config import validate_pipeline_config

client = TestClient(app)


@pytest.fixture
def definition():
    return {
        "pipeline": {"name": "orders_pipeline", "schedule": None},
        "source": {"type": "api", "connection_id": "orders_api", "endpoint": "/orders", "records_path": ["orders"]},
        "destination": {
            "type": "postgres", "connection_id": "postgres", "table": "raw_orders", "write_mode": "upsert",
            "unique_key": ["order_id"], "columns": [{"name": "order_id", "source_field": "order_id"}],
        },
        "transformation": {"enabled": True, "dag_id": "daily_order_summary_dbt"},
    }


def test_health():
    assert client.get("/health").json() == {"status": "ok"}


def test_preview_round_trip(definition):
    response = client.post("/api/v1/pipelines/preview", json=definition)
    assert response.status_code == 200
    assert response.json()["valid"] is True
    assert yaml.safe_load(response.json()["yaml"]) == definition
    assert validate_pipeline_config(yaml.safe_load(response.json()["yaml"])) == definition


def test_rejects_missing_upsert_key(definition):
    del definition["destination"]["unique_key"]
    response = client.post("/api/v1/pipelines/preview", json=definition)
    assert response.status_code == 422
    assert response.json()["detail"][0]["field"] == "destination.unique_key"


def test_rejects_unsupported_source_with_correct_field(definition):
    definition["source"]["type"] = "csv"
    response = client.post("/api/v1/pipelines/preview", json=definition)
    assert response.status_code == 422
    assert response.json()["detail"][0]["field"] == "source.type"


def test_rejects_unknown_fields_instead_of_echoing_them(definition):
    definition["source"]["password"] = "example-secret"
    response = client.post("/api/v1/pipelines/preview", json=definition)
    assert response.status_code == 422
    assert "example-secret" not in response.text


def test_rejects_non_object_body():
    assert client.post("/api/v1/pipelines/preview", json=[]).status_code == 422


@pytest.mark.parametrize("length, expected", [(250, 200), (251, 422)])
def test_airflow_name_length(definition, length, expected):
    definition["pipeline"]["name"] = "a" * length
    assert client.post("/api/v1/pipelines/preview", json=definition).status_code == expected


def test_does_not_modify_input(definition):
    original = copy.deepcopy(definition)
    client.post("/api/v1/pipelines/preview", json=definition)
    assert definition == original
