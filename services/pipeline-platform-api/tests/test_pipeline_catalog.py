import yaml
from fastapi.testclient import TestClient

from pipeline_platform_api import airflow
from pipeline_platform_api.main import app


def pipeline(name):
    return {
        "pipeline": {"name": name, "schedule": None},
        "source": {"type": "api", "connection_id": "source", "endpoint": "/orders", "records_path": []},
        "destination": {"type": "postgres", "connection_id": "db", "table": "orders", "write_mode": "append", "columns": [{"name": "id", "source_field": "id"}]},
        "transformation": {"enabled": False},
    }


def test_pipeline_catalog_returns_sorted_valid_definitions(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path))
    (tmp_path / "b.yaml").write_text(yaml.safe_dump(pipeline("beta")))
    (tmp_path / "a.yaml").write_text(yaml.safe_dump(pipeline("alpha")))
    response = TestClient(app).get("/api/v1/pipelines")
    assert response.status_code == 200
    assert [p["pipeline"]["name"] for p in response.json()["pipelines"]] == ["alpha", "beta"]


def test_missing_or_invalid_catalog_returns_503(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path / "missing"))
    assert TestClient(app).get("/api/v1/pipelines").status_code == 503
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path))
    (tmp_path / "invalid.yaml").write_text("pipeline: [")
    assert TestClient(app).get("/api/v1/pipelines").status_code == 503


def test_activity_returns_safe_recent_run_fields(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path))
    (tmp_path / "orders.yaml").write_text(yaml.safe_dump(pipeline("orders")))
    monkeypatch.setattr(airflow, "_authenticate", lambda: ("http://airflow", "token"))
    def fake_request(request):
        if "/dagRuns?" in request.full_url:
            assert "order_by=-start_date" in request.full_url
            return {"dag_runs": [{"dag_run_id": "manual__1", "state": "success", "run_type": "manual", "start_date": "2026-01-01T00:00:00Z", "end_date": None, "conf": {"private": "secret"}}]}
        return {"is_paused": False}
    monkeypatch.setattr(airflow, "_request_json", fake_request)
    response = TestClient(app).get("/api/v1/pipelines/orders/activity")
    assert response.status_code == 200
    assert response.json() == {"is_paused": False, "runs": [{"dag_run_id": "manual__1", "run_type": "manual", "start_date": "2026-01-01T00:00:00Z", "end_date": None, "state": "success"}]}
    assert "secret" not in response.text


def test_activity_returns_404_for_unknown_pipeline(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path))
    def forbidden(_):
        raise AssertionError("Airflow must not be called")
    monkeypatch.setattr("pipeline_platform_api.main.get_pipeline_activity", forbidden)
    assert TestClient(app).get("/api/v1/pipelines/unknown/activity").status_code == 404


def test_activity_returns_503_if_airflow_unavailable(monkeypatch, tmp_path):
    monkeypatch.setenv("PIPELINE_CONFIG_DIR", str(tmp_path))
    (tmp_path / "orders.yaml").write_text(yaml.safe_dump(pipeline("orders")))
    def fail(_):
        raise airflow.AirflowCatalogError("private detail")
    monkeypatch.setattr("pipeline_platform_api.main.get_pipeline_activity", fail)
    response = TestClient(app).get("/api/v1/pipelines/orders/activity")
    assert response.status_code == 503
    assert "private detail" not in response.text
