import copy

import pytest
import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api.main import app

client = TestClient(app)

@pytest.fixture(autouse=True)
def no_existing_pipelines(monkeypatch):
    monkeypatch.setattr("pipeline_platform_api.main.get_pipelines", lambda: {"pipelines": []})

@pytest.fixture
def payload():
    return {"pipeline": {"name": "daily_sales", "type": "dbt", "schedule": None, "description": "Daily sales"},
            "destination": {"type": "postgres", "connection_id": "warehouse"},
            "model": {"name": "sales", "write_mode": "table"},
            "sql": "select * from {{ ref('raw_orders') }}"}

@pytest.mark.parametrize("mode,fragment", [
    ("table", "materialized='table'"), ("view", "materialized='view'"),
    ("append", "incremental_strategy='append'"), ("upsert", "incremental_strategy='delete+insert'"),
])
def test_creates_model_and_pipeline_from_selected_mode(monkeypatch, payload, mode, fragment):
    saved = []
    class GitHub:
        def submit_transformation(self, *args):
            saved.append(args)
            return {"pipeline_id": args[0], "status": "awaiting_review", "pull_request_url": "https://github.com/a/b/pull/1"}
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", GitHub)
    monkeypatch.setattr("pipeline_platform_api.main.get_destinations", lambda: {"destinations": [{"connection_id": "warehouse"}]})
    payload["model"]["write_mode"] = mode
    if mode == "upsert": payload["model"]["unique_key"] = ["order_id"]
    response = client.post('/api/v1/transformation-pipelines', json=payload)
    assert response.status_code == 201
    pipeline_id, yaml_text, name, sql = saved[0]
    assert pipeline_id == "daily_sales" and name == "sales"
    assert yaml.safe_load(yaml_text)["destination"]["connection_id"] == "warehouse"
    assert fragment in sql and payload["sql"] in sql
    if mode == "upsert": assert "unique_key=['order_id']" in sql

@pytest.mark.parametrize("change", [
    lambda p: p["model"].update(name="../bad"),
    lambda p: p["model"].update(write_mode="upsert"),
    lambda p: p.update(sql="  "),
    lambda p: p["destination"].update(connection_id="missing"),
    lambda p: p["pipeline"].update(schedule="@daily"),
])
def test_invalid_submission_does_not_contact_github(monkeypatch, payload, change):
    monkeypatch.setattr("pipeline_platform_api.main.get_destinations", lambda: {"destinations": [{"connection_id": "warehouse"}]})
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", lambda: pytest.fail("must not contact GitHub"))
    change(payload)
    assert client.post('/api/v1/transformation-pipelines', json=payload).status_code == 422


def test_existing_pipeline_name_is_rejected(monkeypatch, payload):
    monkeypatch.setattr("pipeline_platform_api.main.get_pipelines", lambda: {"pipelines": [{"pipeline": {"name": "daily_sales"}}]})
    assert client.post('/api/v1/transformation-pipelines', json=payload).status_code == 409

def test_deletion_includes_synced_yaml_and_model(monkeypatch, tmp_path, payload):
    import pipeline_platform_api.main as main
    monkeypatch.setenv('PLATFORM_CONTROL_TOKEN', 'control-token')
    definition = {key: payload[key] for key in ('pipeline', 'destination', 'model')}
    (tmp_path / 'models' / 'platform').mkdir(parents=True)
    (tmp_path / 'models' / 'platform' / 'sales.sql').write_text('select 1\n')
    monkeypatch.setattr(main, 'DBT_PROJECT', str(tmp_path))
    monkeypatch.setattr(main, '_pipeline_source_or_404', lambda _: ('daily_sales.yaml', yaml.safe_dump(definition)))
    calls = []
    class GitHub:
        def submit_transformation_deletion(self, *args):
            calls.append(args)
            return {'status': 'awaiting_review'}
    monkeypatch.setattr(main, 'GitHubClient', GitHub)
    result = client.post('/api/v1/pipelines/daily_sales/deletion-requests', headers={'Authorization': 'Bearer control-token'})
    assert result.status_code == 202
    assert calls[0][1] == 'daily_sales.yaml' and calls[0][3:] == ('sales', 'select 1\n')
