import copy

import pytest
import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api.main import app

client = TestClient(app)


@pytest.fixture(autouse=True)
def existing_connections(monkeypatch):
    def list_existing(connection_type):
        if connection_type == "http":
            return [{"connection_id": "orders_api", "type": "api"}]
        if connection_type == "postgres":
            return [{"connection_id": "postgres", "type": "postgres"}]
        raise AssertionError(f"Unexpected connection type: {connection_type}")
    monkeypatch.setattr("pipeline_platform_api.main.list_connections", list_existing)


@pytest.fixture
def definition():
    return {
        "pipeline": {"name": "orders_pipeline", "schedule": None},
        "source": {"type": "api", "connection_id": "orders_api", "endpoint": "/orders", "records_path": ["orders"]},
        "destination": {"type": "postgres", "connection_id": "postgres", "table": "raw_orders", "write_mode": "upsert", "unique_key": ["order_id"], "columns": [{"name": "order_id", "source_field": "order_id"}]},
        "transformation": {"enabled": True, "dag_id": "daily_order_summary_dbt"},
    }


def test_valid_submission_opens_pr(monkeypatch, definition):
    calls = []
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", lambda: [{"dag_id": "daily_order_summary_dbt"}])
    class FakeGitHub:
        def submit(self, pipeline_id, yaml_text):
            calls.append((pipeline_id, yaml.safe_load(yaml_text)))
            return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": "https://github.com/example/repo/pull/1", "pull_request_number": 1}
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", FakeGitHub)
    response = client.post("/api/v1/pipelines", json=definition)
    assert response.status_code == 201
    assert response.json()["status"] == "awaiting_review"
    assert calls == [("orders_pipeline", definition)]


def test_invalid_submission_never_calls_github(monkeypatch, definition):
    definition = copy.deepcopy(definition)
    del definition["destination"]["unique_key"]
    def forbidden():
        raise AssertionError("GitHub should not be called")
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", forbidden)
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", forbidden)
    monkeypatch.setattr("pipeline_platform_api.main.list_connections", forbidden)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 422


def test_existing_pipeline_returns_conflict(monkeypatch, definition):
    from pipeline_platform_api.github import PipelineConflict
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", lambda: [{"dag_id": "daily_order_summary_dbt"}])
    class FakeGitHub:
        def submit(self, pipeline_id, yaml_text):
            raise PipelineConflict("Pipeline already exists")
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", FakeGitHub)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 409


def test_missing_github_config_returns_503(monkeypatch, definition):
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", lambda: [{"dag_id": "daily_order_summary_dbt"}])
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 503


def test_missing_transformation_dag_rejected_before_github(monkeypatch, definition):
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", lambda: [{"dag_id": "another_dag"}])
    def forbidden():
        raise AssertionError("GitHub should not be called")
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", forbidden)
    response = client.post("/api/v1/pipelines", json=definition)
    assert response.status_code == 422
    assert response.json()["detail"] == [{"field": "transformation.dag_id", "message": "Transformation DAG 'daily_order_summary_dbt' was not found"}]


def test_transformations_unavailable_does_not_call_github(monkeypatch, definition):
    from pipeline_platform_api.airflow import AirflowCatalogError
    def unavailable():
        raise AirflowCatalogError("internal details")
    def forbidden():
        raise AssertionError("GitHub should not be called")
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", unavailable)
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", forbidden)
    response = client.post("/api/v1/pipelines", json=definition)
    assert response.status_code == 503
    assert response.json() == {"detail": "Unable to load transformation DAGs"}


def test_disabled_transformation_skips_dag_lookup(monkeypatch, definition):
    definition["transformation"] = {"enabled": False}
    def forbidden():
        raise AssertionError("dbt should not be called")
    class FakeGitHub:
        def submit(self, pipeline_id, yaml_text):
            assert yaml.safe_load(yaml_text)["transformation"] == {"enabled": False}
            return {"pipeline_id": pipeline_id}
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", forbidden)
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", FakeGitHub)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 201


@pytest.mark.parametrize(
    ("section", "connection_id", "message"),
    [
        ("source", "missing_source", "API source connection 'missing_source' was not found"),
        ("destination", "missing_target", "PostgreSQL destination connection 'missing_target' was not found"),
        ("source", "postgres", "API source connection 'postgres' was not found"),
        ("destination", "orders_api", "PostgreSQL destination connection 'orders_api' was not found"),
    ],
)
def test_unknown_or_wrong_type_connection_does_not_call_github(monkeypatch, definition, section, connection_id, message):
    definition[section]["connection_id"] = connection_id
    def forbidden():
        raise AssertionError("GitHub should not be called")
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", forbidden)
    response = client.post("/api/v1/pipelines", json=definition)
    assert response.status_code == 422
    assert response.json()["detail"] == [{"field": f"{section}.connection_id", "message": message}]


@pytest.mark.parametrize("failed_type", ["http", "postgres"])
def test_catalog_unavailable_does_not_call_github(monkeypatch, definition, failed_type):
    from pipeline_platform_api.airflow import AirflowCatalogError
    def list_existing(connection_type):
        if connection_type == failed_type:
            raise AirflowCatalogError("private details")
        return [{"connection_id": "orders_api", "type": "api"}]
    def forbidden():
        raise AssertionError("GitHub should not be called")
    monkeypatch.setattr("pipeline_platform_api.main.list_connections", list_existing)
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", forbidden)
    response = client.post("/api/v1/pipelines", json=definition)
    assert response.status_code == 503
    assert response.json() == {"detail": "Unable to load Airflow connections"}
