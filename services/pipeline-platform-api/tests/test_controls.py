import pytest
from fastapi.testclient import TestClient

from pipeline_platform_api import airflow
from pipeline_platform_api.main import app

client = TestClient(app)
HEADERS = {"Authorization": "Bearer test-token"}


@pytest.fixture(autouse=True)
def configured(monkeypatch):
    monkeypatch.setenv("PLATFORM_CONTROL_TOKEN", "test-token")
    monkeypatch.setattr("pipeline_platform_api.main.pipeline_source", lambda name: ("orders.yaml", "pipeline content") if name == "orders" else None)


@pytest.mark.parametrize("method,path", [
    ("get", "/api/v1/control/access"),
    ("post", "/api/v1/pipelines/orders/runs"),
    ("patch", "/api/v1/pipelines/orders/pause"),
    ("post", "/api/v1/pipelines/orders/runs/run_1/stop"),
    ("post", "/api/v1/pipelines/orders/deletion-requests"),
])
def test_controls_require_a_valid_token(monkeypatch, method, path):
    def forbidden(*args, **kwargs):
        raise AssertionError("External service must not be called")
    monkeypatch.setattr("pipeline_platform_api.main.pipeline_source", forbidden)
    kwargs = {"json": {"is_paused": True}} if method == "patch" else {}
    assert getattr(client, method)(path, **kwargs).status_code == 401
    assert getattr(client, method)(path, headers={"Authorization": "Bearer wrong"}, **kwargs).status_code == 401
    monkeypatch.delenv("PLATFORM_CONTROL_TOKEN")
    assert getattr(client, method)(path, headers=HEADERS, **kwargs).status_code == 503


def test_control_access_and_pipeline_scope(monkeypatch):
    assert client.get("/api/v1/control/access", headers=HEADERS).json() == {"authorized": True}
    def forbidden(*args, **kwargs):
        raise AssertionError("Airflow must not be called")
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", forbidden)
    assert client.post("/api/v1/pipelines/not_in_catalog/runs", headers=HEADERS).status_code == 404


def test_run_pause_and_stop_routes(monkeypatch):
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", lambda dag: {"dag_run_id": "manual__1", "state": "queued"})
    monkeypatch.setattr("pipeline_platform_api.main.set_pipeline_paused", lambda dag, value: {"is_paused": value})
    monkeypatch.setattr("pipeline_platform_api.main.stop_pipeline_run", lambda dag, run: {"dag_run_id": run, "state": "failed"})
    assert client.post("/api/v1/pipelines/orders/runs", headers=HEADERS).status_code == 202
    assert client.patch("/api/v1/pipelines/orders/pause", headers=HEADERS, json={"is_paused": True}).json() == {"is_paused": True}
    assert client.patch("/api/v1/pipelines/orders/pause", headers=HEADERS, json={"is_paused": "false"}).status_code == 422
    response = client.post("/api/v1/pipelines/orders/runs/manual__1/stop", headers=HEADERS)
    assert response.status_code == 202 and response.json()["state"] == "failed"


def test_delete_requests_pr_without_deleting_airflow_dag(monkeypatch):
    calls = []
    class GitHub:
        def submit_deletion(self, *args):
            calls.append(args)
            return {"pipeline_id": "orders", "status": "awaiting_review", "pull_request_url": "https://github.com/example/repo/pull/3"}
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", GitHub)
    response = client.post("/api/v1/pipelines/orders/deletion-requests", headers=HEADERS)
    assert response.status_code == 202
    assert response.json()["status"] == "awaiting_review"
    assert calls == [("orders", "orders.yaml", "pipeline content")]


def test_trigger_does_not_queue_when_paused(monkeypatch):
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))
    calls = []
    def request(url, token, method, path, payload=None):
        calls.append((method, path, payload))
        return {"is_paused": True}
    monkeypatch.setattr(airflow, "_control_request", request)
    with pytest.raises(airflow.AirflowControlConflict):
        airflow.trigger_pipeline("orders")
    assert [call[0] for call in calls] == ["GET"]


def test_airflow_control_calls_and_stop_state(monkeypatch):
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))
    calls = []
    def request(url, token, method, path, payload=None):
        calls.append((method, path, payload))
        if method == "GET" and "/dagRuns/" in path:
            return {"state": "running"}
        if method == "GET":
            return {"is_paused": False}
        if method == "PATCH" and "/dagRuns/" in path:
            return {"dag_run_id": "manual__2026+00:00", "state": "failed"}
        if method == "PATCH":
            return {"is_paused": True}
        return {"dag_run_id": "manual__1", "state": "queued"}
    monkeypatch.setattr(airflow, "_control_request", request)
    assert airflow.trigger_pipeline("orders")["dag_run_id"] == "manual__1"
    assert ("POST", "/api/v2/dags/orders/dagRuns", {"logical_date": None, "conf": {}}) in calls
    assert airflow.set_pipeline_paused("orders", True) == {"is_paused": True}
    assert airflow.stop_pipeline_run("orders", "manual__2026+00:00")["state"] == "failed"
    assert any(method == "PATCH" and "manual__2026%2B00%3A00" in path and payload == {"state": "failed"} for method, path, payload in calls)


def test_completed_run_cannot_be_stopped(monkeypatch):
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))
    calls = []
    def request(url, token, method, path, payload=None):
        calls.append(method)
        return {"state": "success"}
    monkeypatch.setattr(airflow, "_control_request", request)
    with pytest.raises(airflow.AirflowControlConflict):
        airflow.stop_pipeline_run("orders", "manual__1")
    assert calls == ["GET"]


def test_run_error_explains_the_result_may_be_unknown(monkeypatch):
    def fail(_):
        raise airflow.AirflowCatalogError("internal detail")
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", fail)
    response = client.post("/api/v1/pipelines/orders/runs", headers=HEADERS)
    assert response.status_code == 503
    assert "Check run history" in response.json()["detail"]
    assert "internal detail" not in response.text
