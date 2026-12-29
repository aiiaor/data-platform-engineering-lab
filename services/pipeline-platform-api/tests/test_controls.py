import io
from urllib.error import HTTPError

import pytest
from fastapi.testclient import TestClient

from pipeline_platform_api import airflow
from pipeline_platform_api.main import app

client = TestClient(app)


@pytest.fixture(autouse=True)
def configured(monkeypatch):
    monkeypatch.delenv("PLATFORM_CONTROL_TOKEN", raising=False)
    monkeypatch.setattr("pipeline_platform_api.main.pipeline_source", lambda name: ("orders.yaml", "pipeline content") if name == "orders" else None)


def test_unknown_pipeline_is_rejected_without_calling_airflow(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("Airflow must not be called")
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", forbidden)
    assert client.post("/api/v1/pipelines/not_in_catalog/runs").status_code == 404


def test_run_pause_and_stop_routes(monkeypatch):
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", lambda dag: {"dag_run_id": "manual__1", "state": "queued"})
    monkeypatch.setattr("pipeline_platform_api.main.set_pipeline_paused", lambda dag, value: {"is_paused": value})
    monkeypatch.setattr("pipeline_platform_api.main.stop_pipeline_run", lambda dag, run: {"dag_run_id": run, "state": "failed"})
    assert client.post("/api/v1/pipelines/orders/runs").status_code == 202
    assert client.patch("/api/v1/pipelines/orders/pause", json={"is_paused": True}).json() == {"is_paused": True}
    assert client.patch("/api/v1/pipelines/orders/pause", json={"is_paused": "false"}).status_code == 422
    response = client.post("/api/v1/pipelines/orders/runs/manual__1/stop")
    assert response.status_code == 202 and response.json()["state"] == "failed"


def test_transformation_controls_require_catalog_membership(monkeypatch):
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", lambda: [{"dag_id": "daily_summary"}])
    monkeypatch.setattr("pipeline_platform_api.main.get_pipeline_activity", lambda dag: {"is_paused": False, "runs": []})
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", lambda dag: {"dag_run_id": "manual__1", "state": "queued"})
    monkeypatch.setattr("pipeline_platform_api.main.set_pipeline_paused", lambda dag, value: {"is_paused": value})

    assert client.get("/api/v1/transformations/daily_summary/activity").json() == {"is_paused": False, "runs": []}
    assert client.post("/api/v1/transformations/daily_summary/runs").status_code == 202
    assert client.patch("/api/v1/transformations/daily_summary/pause", json={"is_paused": True}).json() == {"is_paused": True}
    assert client.patch("/api/v1/transformations/daily_summary/pause", json={"is_paused": "false"}).status_code == 422
    assert client.post("/api/v1/transformations/unlisted/runs").status_code == 404
    assert client.patch("/api/v1/transformations/unlisted/pause", json={"is_paused": True}).status_code == 404
    assert client.get("/api/v1/transformations/unlisted/activity").status_code == 404


def test_transformation_controls_fail_closed_if_catalog_unavailable(monkeypatch):
    def fail():
        raise airflow.AirflowCatalogError("private detail")
    monkeypatch.setattr("pipeline_platform_api.main.list_transformation_dags", fail)
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", lambda dag: pytest.fail("must not trigger"))
    response = client.post("/api/v1/transformations/daily_summary/runs")
    assert response.status_code == 503
    assert "private detail" not in response.text


def test_delete_requests_pr_without_deleting_airflow_dag(monkeypatch):
    calls = []
    class GitHub:
        def submit_deletion(self, *args):
            calls.append(args)
            return {"pipeline_id": "orders", "status": "awaiting_review", "pull_request_url": "https://github.com/example/repo/pull/3"}
    monkeypatch.setattr("pipeline_platform_api.main.GitHubClient", GitHub)
    response = client.post("/api/v1/pipelines/orders/deletion-requests")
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


@pytest.mark.parametrize("missing_on", ["GET", "PATCH"])
def test_stop_returns_404_when_airflow_run_is_missing(monkeypatch, missing_on):
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))
    calls = []

    def urlopen(request, timeout):
        method = request.get_method()
        calls.append(method)
        if method == missing_on:
            raise HTTPError(request.full_url, 404, "Not Found", {}, None)
        return io.BytesIO(b'{"state": "running"}')

    monkeypatch.setattr(airflow, "urlopen", urlopen)
    response = client.post("/api/v1/pipelines/orders/runs/missing-run/stop")
    assert response.status_code == 404
    assert response.json() == {"detail": "Pipeline run not found in Airflow"}
    assert calls == (["GET"] if missing_on == "GET" else ["GET", "PATCH"])


def test_stop_keeps_other_airflow_errors_as_503(monkeypatch):
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))

    def urlopen(request, timeout):
        raise HTTPError(request.full_url, 500, "Internal Server Error", {}, None)

    monkeypatch.setattr(airflow, "urlopen", urlopen)
    response = client.post("/api/v1/pipelines/orders/runs/manual__1/stop")
    assert response.status_code == 503
    assert "Could not confirm" in response.json()["detail"]


def test_run_error_explains_the_result_may_be_unknown(monkeypatch):
    def fail(_):
        raise airflow.AirflowCatalogError("internal detail")
    monkeypatch.setattr("pipeline_platform_api.main.trigger_pipeline", fail)
    response = client.post("/api/v1/pipelines/orders/runs")
    assert response.status_code == 503
    assert "Check run history" in response.json()["detail"]
    assert "internal detail" not in response.text
