import copy
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api.editing import render_model
from pipeline_platform_api.main import app

client = TestClient(app)


@pytest.fixture
def state(monkeypatch, tmp_path):
    import pipeline_platform_api.main as main
    monkeypatch.setattr(main, "DBT_PROJECT", str(tmp_path))
    data = {"pipeline": {"name": "orders", "schedule": None},
            "source": {"type": "api", "connection_id": "orders_api", "endpoint": "/orders", "records_path": ["orders"]},
            "destination": {"type": "postgres", "connection_id": "warehouse", "table": "raw_orders", "write_mode": "append", "columns": [{"name": "order_id", "source_field": "id"}]},
            "transformation": {"enabled": False}}
    obj = {"config": data, "calls": []}
    monkeypatch.setattr(main, "pipeline_source", lambda name: ("orders.yaml", yaml.safe_dump(obj["config"], sort_keys=False)) if name == "orders" else None)
    monkeypatch.setattr(main, "get_sources", lambda: {"sources": [{"connection_id": "orders_api"}, {"connection_id": "new_api"}]})
    monkeypatch.setattr(main, "get_transformations", lambda: {"transformations": [{"dag_id": "report"}]})
    class GitHub:
        def submit_edit(self, pipeline_id, files):
            obj["calls"].append((pipeline_id, files))
            return {"pipeline_id": pipeline_id, "status": "awaiting_review", "pull_request_url": "https://github.com/a/b/pull/1"}
    monkeypatch.setattr(main, "GitHubClient", GitHub)
    return obj, tmp_path


def snapshot():
    response = client.get('/api/v1/pipelines/orders/edit')
    assert response.status_code == 200
    return response.json()


def test_edit_opens_a_pull_request(state):
    obj, _ = state
    response = client.get('/api/v1/pipelines/orders/edit')
    assert response.status_code == 200
    snap = response.json()
    source = {**snap['config']['source'], 'endpoint': '/new-orders'}
    request = {'revision': snap['revision'], 'source': source, 'transformation': snap['config']['transformation']}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 202
    assert len(obj['calls']) == 1


def test_ingestion_edit_preserves_entire_destination_and_validates_connections(state):
    obj, _ = state
    before = copy.deepcopy(obj['config']['destination'])
    snap = snapshot()
    request = {'revision': snap['revision'], 'source': {'type': 'api', 'connection_id': 'new_api', 'endpoint': '/v2', 'records_path': []}, 'transformation': {'enabled': True, 'dag_id': 'report'}}
    response = client.post('/api/v1/pipelines/orders/edit-requests', json=request)
    assert response.status_code == 202
    files = obj['calls'][0][1]
    old, new = files['data-pipelines/dags/config/pipelines/orders.yaml']
    assert yaml.safe_load(old)['destination'] == before == yaml.safe_load(new)['destination']
    assert yaml.safe_load(new)['source']['connection_id'] == 'new_api'
    assert yaml.safe_load(new)['transformation']['dag_id'] == 'report'
    request['destination'] = {'type': 'postgres', 'connection_id': 'other'}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 422
    assert len(obj['calls']) == 1


def test_stale_snapshot_and_noop_rejected(state):
    obj, _ = state
    snap = snapshot()
    request = {'revision': snap['revision'], 'source': snap['config']['source'], 'transformation': snap['config']['transformation']}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 422
    obj['config']['source']['endpoint'] = '/changed'
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 409
    assert not obj['calls']


def test_dbt_edit_preserves_destination_and_model_name(state):
    obj, tmp = state
    obj['config'] = {'pipeline': {'name': 'orders', 'type': 'dbt', 'schedule': None, 'description': 'before'},
                     'destination': {'type': 'postgres', 'connection_id': 'warehouse'},
                     'model': {'name': 'daily_orders', 'write_mode': 'table'}}
    model = tmp / 'models' / 'platform' / 'daily_orders.sql'
    model.parent.mkdir(parents=True)
    model.write_text(render_model(obj['config']['model'], 'select 1 as order_id'))
    snap = snapshot()
    assert snap['sql'] == 'select 1 as order_id\n'
    request = {'revision': snap['revision'], 'description': 'after', 'write_mode': 'upsert', 'unique_key': ['order_id'], 'sql': 'select 2 as order_id'}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 202
    files = obj['calls'][0][1]
    new = yaml.safe_load(files['data-pipelines/dags/config/pipelines/orders.yaml'][1])
    assert new['destination'] == obj['config']['destination']
    assert new['model']['name'] == 'daily_orders'
    assert 'delete+insert' in files['data-pipelines/dbt/order_analytics/models/platform/daily_orders.sql'][1]
    request['model'] = {'name': 'different'}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 422


def test_dbt_stale_model_and_nonstandard_header_rejected(state):
    obj, tmp = state
    obj['config'] = {'pipeline': {'name': 'orders', 'type': 'dbt', 'schedule': None}, 'destination': {'type': 'postgres', 'connection_id': 'warehouse'}, 'model': {'name': 'daily_orders', 'write_mode': 'table'}}
    model = tmp / 'models' / 'platform' / 'daily_orders.sql'
    model.parent.mkdir(parents=True)
    model.write_text(render_model(obj['config']['model'], 'select 1'))
    snap = snapshot()
    model.write_text(render_model(obj['config']['model'], 'select 2'))
    request = {'revision': snap['revision'], 'description': '', 'write_mode': 'table', 'sql': 'select 3'}
    assert client.post('/api/v1/pipelines/orders/edit-requests', json=request).status_code == 409
    model.write_text('select 1')
    assert client.get('/api/v1/pipelines/orders/edit').status_code == 409
    assert not obj['calls']
