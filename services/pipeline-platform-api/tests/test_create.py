import copy

import pytest
import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api.main import app

client = TestClient(app)


@pytest.fixture
def definition():
    return {
        "pipeline": {"name": "orders_pipeline", "schedule": None},
        "source": {"type": "api", "connection_id": "orders_api", "endpoint": "/orders", "records_path": ["orders"]},
        "destination": {"type": "postgres", "connection_id": "postgres", "table": "raw_orders", "write_mode": "upsert", "unique_key": ["order_id"], "columns": [{"name": "order_id", "source_field": "order_id"}]},
        "transformation": {"enabled": True, "model": "restaurant_totals"},
    }


def test_valid_submission_opens_pr(monkeypatch, definition):
    calls = []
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
    assert client.post("/api/v1/pipelines", json=definition).status_code == 422


def test_existing_pipeline_returns_conflict(monkeypatch, definition):
    from pipeline_platform_api.github import PipelineConflict
    class FakeGitHub:
        def submit(self, pipeline_id, yaml_text):
            raise PipelineConflict("Pipeline already exists")
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", FakeGitHub)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 409


def test_missing_github_config_returns_503(monkeypatch, definition):
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GITHUB_REPOSITORY", raising=False)
    assert client.post("/api/v1/pipelines", json=definition).status_code == 503
