import io
import json
from urllib.error import URLError

import pytest
from fastapi.testclient import TestClient

from pipeline_platform_api import airflow
from pipeline_platform_api.main import app


@pytest.fixture
def airflow_environment(monkeypatch):
    monkeypatch.setenv("AIRFLOW_API_URL", "http://airflow.example:8080")
    monkeypatch.setenv("AIRFLOW_API_USERNAME", "catalog-user")
    monkeypatch.setenv("AIRFLOW_API_PASSWORD", "test-password")


def test_sources_read_all_pages_and_return_only_safe_fields(monkeypatch, airflow_environment):
    requests = []
    def fake_urlopen(request, timeout):
        assert timeout == 10
        requests.append(request)
        if request.full_url.endswith("/auth/token"):
            assert json.loads(request.data) == {"username": "catalog-user", "password": "test-password"}
            payload = {"access_token": "test-token"}
        elif "offset=0" in request.full_url:
            assert request.get_header("Authorization") == "Bearer test-token"
            payload = {"total_entries": 3, "connections": [
                {"connection_id": "orders_api", "conn_type": "http", "host": "private-host", "password": "private-password"},
                {"connection_id": "target_db", "conn_type": "postgres", "login": "private-user"},
            ]}
        else:
            assert "offset=2" in request.full_url
            payload = {"total_entries": 3, "connections": [{"connection_id": "other_api", "conn_type": "http"}]}
        return io.BytesIO(json.dumps(payload).encode())
    monkeypatch.setattr(airflow, "urlopen", fake_urlopen)
    response = TestClient(app).get("/api/v1/sources")
    assert response.status_code == 200
    assert response.json() == {"sources": [
        {"connection_id": "orders_api", "type": "api"},
        {"connection_id": "other_api", "type": "api"},
    ]}
    assert "private" not in response.text
    assert len(requests) == 3


def test_destinations_only_return_postgres(monkeypatch, airflow_environment):
    def fake_request(request):
        if request.full_url.endswith("/auth/token"):
            return {"access_token": "token"}
        return {"total_entries": 2, "connections": [
            {"connection_id": "orders_api", "conn_type": "http"},
            {"connection_id": "postgres", "conn_type": "postgres", "password": "secret"},
        ]}
    monkeypatch.setattr(airflow, "_request_json", fake_request)
    response = TestClient(app).get("/api/v1/destinations")
    assert response.status_code == 200
    assert response.json() == {"destinations": [{"connection_id": "postgres", "type": "postgres"}]}


@pytest.mark.parametrize("endpoint", ["sources", "destinations"])
def test_missing_credentials_returns_unavailable(monkeypatch, endpoint):
    monkeypatch.delenv("AIRFLOW_API_PASSWORD", raising=False)
    response = TestClient(app).get(f"/api/v1/{endpoint}")
    assert response.status_code == 503
    assert response.json() == {"detail": "Unable to load Airflow connections"}


def test_airflow_network_error_is_not_exposed(monkeypatch, airflow_environment):
    def fail(*args, **kwargs):
        raise URLError("private internal detail")
    monkeypatch.setattr(airflow, "urlopen", fail)
    response = TestClient(app).get("/api/v1/sources")
    assert response.status_code == 503
    assert "private internal detail" not in response.text


def test_incomplete_catalog_is_an_error(monkeypatch, airflow_environment):
    def fake_request(request):
        if request.full_url.endswith("/auth/token"):
            return {"access_token": "token"}
        return {"total_entries": 1, "connections": []}
    monkeypatch.setattr(airflow, "_request_json", fake_request)
    assert TestClient(app).get("/api/v1/sources").status_code == 503


def test_transformations_only_include_tagged_dags_from_all_pages(monkeypatch, airflow_environment):
    def fake_request(request):
        if request.full_url.endswith("/auth/token"):
            return {"access_token": "token"}
        assert request.get_header("Authorization") == "Bearer token"
        if "offset=0" in request.full_url:
            return {"total_entries": 3, "dags": [
                {"dag_id": "ingest_orders", "tags": []},
                {"dag_id": "daily_order_summary_dbt", "tags": [{"name": "transformation"}]},
            ]}
        assert "offset=2" in request.full_url
        return {"total_entries": 3, "dags": [
            {"dag_id": "another_transform", "tags": [{"name": "transformation"}]},
        ]}
    monkeypatch.setattr(airflow, "_request_json", fake_request)
    response = TestClient(app).get("/api/v1/transformations")
    assert response.status_code == 200
    assert response.json() == {"transformations": [
        {"dag_id": "another_transform"}, {"dag_id": "daily_order_summary_dbt"},
    ]}


def test_transformation_dag_catalog_error_is_unavailable(monkeypatch, airflow_environment):
    def fake_request(request):
        if request.full_url.endswith("/auth/token"):
            return {"access_token": "token"}
        return {"total_entries": 1, "dags": []}
    monkeypatch.setattr(airflow, "_request_json", fake_request)
    response = TestClient(app).get("/api/v1/transformations")
    assert response.status_code == 503
    assert response.json() == {"detail": "Unable to load transformation DAGs"}
